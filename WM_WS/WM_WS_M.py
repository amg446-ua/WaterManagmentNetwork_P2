import socket
import sys
import struct
import threading
import time
from kafka import KafkaProducer
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable, KafkaError
import os
import requests
from  requests.exceptions import RequestException
from crypto import autenticacion_estacion, descencriptar_clave_sesion, encriptar_text, descencriptar_text
import hashlib
import ssl

FORMAT = "utf-8"
HEADER = 1024

# Servidor de WM_Central para compartir entre hilos
sock_central = None
producer_kafka = None
consumer_ordenes = None
conn_engine = None
orden_pendiente = None
bloq = False
bloqueada = False
claveSesion = None
credencial_actual = None
evento_revocada = threading.Event()
evento_reautenticar = threading.Event() 
lock_envio = threading.Lock()

def enviar_utf(sock, texto):
    clave = claveSesion
    if clave is not None and sock is sock_central:
        texto = encriptar_text(texto, clave)
    datos = texto.encode(FORMAT)
    header = struct.pack('>H', len(datos))
    #sock.sendall(header + datos)
    with lock_envio:
        sock.sendall(header + datos)

def recibir_exacto(sock, n):
    datos = b""
    while len(datos) < n:
        trozo = sock.recv(n - len(datos))
        if not trozo:
            return None          # conexión cerrada
        datos += trozo
    return datos

def recibir_utf(sock):
    header = recibir_exacto(sock, 2)
    
    if header is None:
        return ""
    longitud = struct.unpack('>H', header)[0]
    datos = recibir_exacto(sock, longitud)
    if datos is None:
        return ""
    texto = datos.decode(FORMAT)
    
    clave = claveSesion
    if clave is not None and sock is sock_central:
        try:
            texto = descencriptar_text(texto, clave)
        except Exception:
            print("[WM_WS_M] Mensajes con WM_Central no comprensibles")
            return ""
    return texto

def hilo_cliente_central(estacion_id, ADDR):
    global sock_central, claveSesion
    
    revocada = False
    central_caida = False
    while True:
        if revocada:
            #print("[WM_WS_M] Claves revocadas por central. Escribe 'r'/'R' para su reautenticación.")
            evento_revocada.set()
            evento_reautenticar.wait()
            evento_reautenticar.clear()
            revocada = False
        cliente = None
        try:
            #cliente = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            context = ssl.create_default_context(cafile=CERTIFICADO)
            cliente = context.wrap_socket(sock, server_hostname=ADDR[0])
            
            cliente.connect(ADDR)
            print(f"Establecida conexión en [{ADDR}]")

            trama, clave_privada = autenticacion_estacion(estacion_id, credencial_actual)
            
            print("Envio de autenticación de: ", estacion_id)
            enviar_utf(cliente, trama)
            respuesta = recibir_utf(cliente)
            print("Recibo del Servidor: ", respuesta)
                
            if respuesta.startswith("STATUS#OK"):
                # Obtenemos la clave de sesión y la desencriptamos
                claveSesion = descencriptar_clave_sesion(clave_privada, respuesta.split("#")[2])
                if os.getenv("CORROMPER_CLAVE"):
                    claveSesion = os.urandom(32)
                    print("[WM_WS_M] Clave de sesión alterada")
                print("Clave de sesión recibida: ", len(claveSesion), " bytes")
                print("Huella:", hashlib.sha256(claveSesion).hexdigest()[:8])
                print("[WM_WS_M] Validación correcta en Central. Manteniendo conexión con [WM_Central]")
                if central_caida:
                    print("[WM_WS_M] Conexión con WM_Central restablecida.")
                    central_caida = False
                    
                sock_central = cliente

                # Si el Engine ya estaba conectado, reanunciamos su estado a Central
                if conn_engine:
                    estado = "FUERA_DE_SERVICIO" if bloqueada else "DISPONIBLE"
                    #id_ws = MENSAJE.split("#")[1]
                    enviar_utf(cliente, f"CONNECT#{estacion_id}#{estado}")
                # Mantenemos conexión con WM_Central para notificar estado 
                # de WS y actualizar estado en la bbdd
                while True:
                    mensaje = recibir_utf(cliente)
                    print(f"Mensaje: {mensaje}")
                    if mensaje == "STATUS#REVOCADA":
                        print("[WM_WS_M] Central ha revocado las claves de esta estación.")
                        revocada = True
                        break
                    if not mensaje:
                        print("[WM_WS_M] Conexión cerrada por Central")
                        break
                    print(f"[WM_WS_M] Mensaje recibido de Central: {mensaje}")
            elif "TOKEN_CADUCADO" in respuesta:
                print("[WM_WS_M] El token ha caducado. Autentícate de nuevo desde el menú.")
                revocada = True
            else:
                print("[WM_WS_M] Imposible conectar con WM_Central. Reintento cada 3 segundos")
                central_caida = True
                #cliente.close()
                #sock_central = None

        except Exception as e:
            print(f"[WM_WS_M] Error en canal con [WM_Central]: {e}")
        finally:
            if cliente:
                cliente.close()
            sock_central = None
            claveSesion = None
            time.sleep(3)

    """
def menu_monitor():
    while True:
        opcion = input().strip().lower()
        if opcion == "r":
            if revocada:
                evento_reautenticar.set()
            else:
                print("[WM_WS_M] No hace falta, sigues con la clave")
    """


def splitear(mensaje):
    tramos = mensaje.split("#")
    return tramos

def enviar_kafka_cifrado(mensaje, estacion_id):
    clave = claveSesion
    
    if claveSesion is None:
        print("[WM_WS_M] No hay clave de sesión. No se puede enviar a Central")
        return
    text_encript = encriptar_text(mensaje, clave)
    producer_kafka.send('eventos-riego', value=text_encript.encode(FORMAT), key=estacion_id.encode(FORMAT))
    producer_kafka.flush()

def atender_engine(conn, MENSAJE):
    global producer_kafka, orden_pendiente, bloq, claveSesion
    try:    
        while True:
            if orden_pendiente:
                orden_a_enviar = orden_pendiente
                orden_pendiente = None
                conn.sendall(f"ORDEN#{orden_a_enviar}".encode(FORMAT))
                respuesta = conn.recv(HEADER).decode(FORMAT)
                print(f"[WM_WS_M] Engine respondió a la orden: {respuesta}")
                if orden_a_enviar == "BLOQUEAR" and respuesta.startswith("OK#FIN"):
                    bloq = True
            else:
                conn.sendall("PING_HEALTH".encode(FORMAT))
                respuesta = conn.recv(HEADER).decode(FORMAT)

            if not respuesta:
                print("[WM_WS_M] ERROR: El Engine se ha desconectado inesperadamente")
                if sock_central:
                    tramo = splitear(MENSAJE)
                    enviar_utf(sock_central, f"ALERT#{tramo[1]}#FUGA")
                    print("[WM_WS_M] Notificada alerta de FUGA a Central (Engine caído)")
                break

            elif respuesta == "KO":
                print("[WM_WS_M] ALERTA: El Engine ha sufrido un error (fuga/avería)")
                if sock_central:
                    tramo = splitear(MENSAJE)
                    enviar_utf(sock_central, f"ALERT#{tramo[1]}#FUGA")
                    print("[WM_WS_M] Notificada alerta de FUGA a Central.")
                else:
                    print("[WM_WS_M] No hay conexión con Central; alerta no enviada.")
                break

            else:
                # Mensaje esperado: OK | OK#REGANDO#caudal#volumen | OK#FIN#volumen_total            
                """
                Lo quitamos para poder ver bien el menú.
                """
                #if respuesta == "OK":
                    #print(f"[WM_WS_M] Health Check: OK")
                    
                    
                trama = respuesta.split("#")

                if len(trama) > 1 and trama[1] == "REGANDO":
                    caudal, volumen = trama[2], trama[3]
                    print(f"[WM_WS_M] Regando -> Caudal: {caudal} L/min, Volumen: {volumen} L")
                    tramo = splitear(MENSAJE)
                    tipo = "DATOS"
                    mensaje_kafka = f"{tipo}#{tramo[1]}#{caudal}#{volumen}"
                    enviar_kafka_cifrado(mensaje_kafka, tramo[1])
                    

                elif len(trama) > 1 and trama[1] == "FIN":
                    volumen_total = trama[2]
                    print(f"[WM_WS_M] Riego finalizado. Volumen total: {volumen_total} L")
                    tramo = splitear(MENSAJE)
                    if bloq:
                        tipo = "FIN"
                        mensaje_kafka = f"{tipo}#{tramo[1]}#{volumen_total}#BLOQUEO"
                        enviar_kafka_cifrado(mensaje_kafka, tramo[1])                        
                        bloq = False
                    else:
                        tipo = "FIN"
                        mensaje_kafka = f"{tipo}#{tramo[1]}#{volumen_total}#NORMAL"
                        enviar_kafka_cifrado(mensaje_kafka, tramo[1])

            time.sleep(1)
    except (OSError, ConnectionError) as e:
        #print(f"Respuesta: {respuesta}")
        print(f"Error en la conexión con el Engine: {e}")
        tramo = splitear(MENSAJE)
        mensaje = "ALERT#"+tramo[1]+"#FUGA"
        if sock_central:
            enviar_utf(sock_central, mensaje)
    finally:
        conn.close();
        print("Conexión cerrada con [WM_WS_E]")

# Hace de servidor con WM_WS_E
def server(IP_WS, PORT_WS, MENSAJE):
    
    global sock_central, conn_engine

    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((IP_WS, PORT_WS))

    s.listen(1)
    partes = splitear(MENSAJE)
    try:
        while True:
            print(f"[WM_WS_M] Esperando conexión del Engine en el puerto {PORT_WS}...") 
            conn, addr = s.accept()
            conn_engine = conn

            if sock_central:
                enviar_utf(sock_central, f"CONNECT#{partes[1]}#DISPONIBLE")
            else:
                print("[WM_WS_M] No hay conexión con Central; alta de Engine no notificada.")
            
            print(f"[WM_WS_M] Engine conectado desde {addr}")
            
            # Hacemos que se quede en otro bucle while para que siga atendiendo peticiones de WM_WS_E 
            # después de haber cerrado una conexión con este
            atender_engine(conn, MENSAJE)
            conn_engine = None
    finally:
        s.close()

def escuchar_ordenes(MENSAJE):
    global conn_engine, orden_pendiente, bloqueada
    tramo = splitear(MENSAJE)
    mi_id = tramo[1]

    print(f"[WM_WS_M] Escuchando órdenes de Central para {mi_id}...")

    for mensaje in consumer_ordenes:
        """
        valor = mensaje.value.decode(FORMAT)
        partes = valor.split("#")

        if len(partes) < 2:
            consumer_ordenes.commit()
            continue
        
        id_estacion = partes[0]
        orden = partes[1]

        # id_estacion aqui no es un id porque en este mensaje que va a todos se pone un TODOS
        if mi_id != id_estacion and id_estacion != "TODAS":
            consumer_ordenes.commit()
            continue
        """
        if mensaje.key:
            id_clave = mensaje.key.decode(FORMAT)
        else:
            id_clave = None
        
        if id_clave != mi_id:
            consumer_ordenes.commit()
            continue
        
        clave = claveSesion
        
        if clave is None:
            print("[WM_WS_M] Orden descartada no hay clave de sesión")
            consumer_ordenes.commit()
            continue
        try:
            valor = descencriptar_text(mensaje.value.decode(FORMAT), clave)
        except Exception:
            print("[WM_WS_M] Orden descartada: no se pudo descifrar.")
            consumer_ordenes.commit()
            continue
        
        partes = valor.split("#")
        if len(partes) < 2 or partes[0] != mi_id:
            consumer_ordenes.commit()
            continue
        
        orden = partes[1]
        
        print(f"[WM_WS_M] Orden recibida de Central: {orden}")

        if orden == "INICIAR_RIEGO":
            if bloqueada:
                print("[WM_WS_M] Estación bloqueada; orden de riego descartada.")
            elif conn_engine:
                orden_pendiente = "INICIAR_RIEGO"
                print("[WM_WS_M] INICIAR_RIEGO encolada para el próximo ciclo de PING_HEALTH.")
            else:
                print("[WM_WS_M] No hay Engine conectado; orden descartada.")
        
        elif orden == "BLOQUEAR":
            print("[WM_WS_M] Orden de bloqueo recibida.")
            bloqueada = True
            if sock_central:
                tramo = splitear(MENSAJE)
                enviar_utf(sock_central, f"CONNECT#{tramo[1]}#FUERA_DE_SERVICIO")
                print("[WM_WS_M] Estado FUERA_DE_SERVICIO notificado a Central.")
            else:
                print("[WM_WS_M] No hay conexión con Central; bloqueo no notificado.")

            if conn_engine:
                orden_pendiente = "BLOQUEAR"
                print("[WM_WS_M] BLOQUEAR encolada para el próximo ciclo de PING_HEALTH (cortar riego si lo hay)")
            else:
                print("[WM_WS_M] No hay ningún Engine conectado y no hay riego que cortar")

        elif orden == "ACTIVAR":
            print("[WM_WS_M] Orden de activación recibida.")
            bloqueada = False
            if sock_central:
                tramo = splitear(MENSAJE)
                if conn_engine:
                    enviar_utf(sock_central, f"CONNECT#{tramo[1]}#DISPONIBLE")
                    print("[WM_WS_M] Estado DISPONIBLE notificado a Central.")
                else:
                    enviar_utf(sock_central, f"ALERT#{tramo[1]}#FUGA")
                    print("[WM_WS_M] Sin Engine conectado: la estación sigue averiada (FUGA).")
            else:
                print("[WM_WS_M] No hay conexión con Central; activación no notificada.")
        
        consumer_ordenes.commit()
        
##################################################################################
##################################################################################
##                              PRÁCTICA 2                                      ##
##################################################################################
##################################################################################

REGISTRY_URL = os.getenv("REGISTRY_URL", "https://localhost:8443")
CERTIFICADO = os.getenv("CERT_REGISTRY", "../certs/cert.pem")

"""
def registrar_estacion(estacion_id, direccion, ubicacion):
    #endpoint = "https://localhost:8443"
    certificado  = "../certs/cert.pem"
    
    datos = {"id": estacion_id, "direccion": direccion, "ubicacion": ubicacion}
    try:
        peticion = requests.post(f"{REGISTRY_URL}/estaciones", json=datos, verify=certificado, timeout=5)
    except (RequestException, OSError) as e:
        print(f"[WM_WS_M]: No se pudo conectar con WM_Registry: {e}")
        return None
    
    if peticion.status_code == 201:
        return peticion.json()["credencial"]
    
    print(f"[WM_WS_M] Registro doengado: {peticion.status_code}: {peticion.json().get('detail')}")
    return None

def eliminar_estacion(estacion_id, credencial):
    #endpoint = "https://localhost:8443"
    certificado  = "../certs/cert.pem"
    
    try:
        peticion = requests.delete(f"{REGISTRY_URL}/estaciones/{estacion_id}",
                                    headers={"x-credencial": credencial}, verify=certificado, timeout=5)
    except (RequestException, OSError) as e:
        print(f"[WM_WS_M]: No se pudo conectar con WM_Registry: {e}")
        return False

    return peticion.status_code == 200

def autenticar_estacion(estacion_id, credencial):
    #endpoint = "https://localhost:8443"
    certificado  = "../certs/cert.pem"
    
    try:
        peticion = requests.post(f"{REGISTRY_URL}/estaciones/{estacion_id}/autenticar",
                                headers={"x-credencial": credencial}, verify=certificado, timeout=5)
    
    except (RequestException, OSError) as e:
        print(f"[WM_WS_M]: No se pudo conectar con WM_Registry: {e}")
        return False
    return peticion.status_code == 200

CARPETA_CRED = os.getenv("CARPETA_CREDENCIALES", ".")

def leer_documento_credencial(estacion_id):
    direccion = os.path.join(CARPETA_CRED, f"credencial-{estacion_id}.txt")
    if not os.path.exists(direccion):
        return None
    with open(direccion) as fichero:
        return fichero.read().strip()
    

def generar_fichero(estacion_id, cred):
    file = open(os.path.join(CARPETA_CRED, f"credencial-{estacion_id}.txt"), "w")
    file.write(cred)
    file.close()
"""
#CERTIFICADO = "../certs/cert.pem"
def darAltaEstacion(estacion_id, ubicacion, direccion):
    try:
        respuesta = requests.post(f"{REGISTRY_URL}/estaciones/",
                                json={"id": estacion_id, "ubicacion": ubicacion, "direccion": direccion},
                                verify=CERTIFICADO,
                                timeout=5)
        
        if respuesta.status_code == 409:
            print("La estación ya está registrada")
            return False
        
        respuesta.raise_for_status()
        credencial = respuesta.json()["credencial"]
        
        with open(f"credencial-{estacion_id}.txt", "w") as f:
            f.write(credencial)
        os.chmod(f"credencial-{estacion_id}.txt", 0o600)
        print("La estación se ha dado de alta correctamente")
        return True
    except RequestException as e:
        print(f"Error en la petición: {e}")

def darBajaEstacion(estacion_id):
    credencial = ""
    try:
        with open(f"credencial-{estacion_id}.txt") as f:
            credencial = f.read().strip()
    except FileNotFoundError:
        credencial = None
        
        
    if credencial is None:
        print(f"No hay credencial guardada para: {estacion_id}")
        return False
    
    try:
        respuesta = requests.delete(f"{REGISTRY_URL}/estaciones/{estacion_id}",
                                    headers={"X-credencial": credencial},
                                    verify=CERTIFICADO,
                                    timeout=5)
        respuesta.raise_for_status()
        os.remove(f"credencial-{estacion_id}.txt")
        print(f"La estación: {estacion_id} se ha dado de baja correctamente")
        return True
    except RequestException as e:
        print(f"Error en la petición: {e}")
        return False

def autenticarEstacion(estacion_id):
    credencial = ""
    try:
        with open(f"credencial-{estacion_id}.txt") as f:
            credencial = f.read().strip()
    except FileNotFoundError:
        credencial = None
    
    if credencial is None:
        print(f"La estación: {estacion_id} no está dada de alta")
        return None
    
    try:
        respuesta = requests.post(f"{REGISTRY_URL}/estaciones/{estacion_id}/autenticar",
                                    headers={"X-Credencial": credencial},
                                    verify=CERTIFICADO,
                                    timeout=5)
        respuesta.raise_for_status()
        print(f"La estación {estacion_id} ha sido autenticada correctamente")
        return respuesta.json()["token"]
    except RequestException as e:
        print(f"Error en al petición: {e}")
        return None
    
def menu(estacion_id, ubicacion, direccion):
    while True:
        print("1. ALTA\n")
        print("2. BAJA\n")
        print("3. AUTENTICACIÓN\n")
        print("4. Salir\n")
        try:
            op = int(input("Opción: "))
        except ValueError:
            print("Opción inválida")
            continue

        if op == 1:
            darAltaEstacion(estacion_id, ubicacion, direccion)
        if op == 2:
            darBajaEstacion(estacion_id)
        if op == 3:
            credencial = autenticarEstacion(estacion_id)
            if credencial is not None:
                return credencial
        elif op == 4:
            return None

##########################################################
#                           MAIN                         #
##########################################################
def main():
    global producer_kafka, consumer_ordenes, credencial_actual
    print("#################################################################")
    if(len(sys.argv) == 7):
        IP_SERVIDOR_CENTRAL = sys.argv[1]
        #PORT_CENTRAL = int(sys.argv[2])
        MENSAJE = sys.argv[3]
        #ADDR = (IP_SERVIDOR_CENTRAL, PORT_CENTRAL)
        IP_WS = sys.argv[4]
        #PORT_WS = int(sys.argv[5])
        BROKER = sys.argv[6]

        try:
            PORT_CENTRAL = int(sys.argv[2])
            PORT_WS = int(sys.argv[5])
            
        except ValueError:
            print("ERROR: Los puertos tienen que ser números enteros")
            return

        if ":" not in BROKER:
            print(f"ERROR: El broker tiene que tener formato IP:PUERTO, recibido: '{BROKER}'")
            return

        ADDR = (IP_SERVIDOR_CENTRAL, PORT_CENTRAL)

        try:
            producer_kafka = KafkaProducer(
                bootstrap_servers=BROKER,
                api_version=(2, 8, 0)
            )

            consumer_ordenes = KafkaConsumer(
                'ordenes-central',
                bootstrap_servers=BROKER,
                api_version=(2, 8, 0),
                auto_offset_reset='latest',
                enable_auto_commit=False,
                group_id=f'monitor-{MENSAJE.split("#")[1]}'
            )
            print("[WM_WS_M] Conectado al broker de Kafka.")
    
        except NoBrokersAvailable:
            print("[WM_WS_M] Error: El servidor de Kafka no está disponible o la dirección es incorrecta")
            
        except KafkaError as e:
            print(f"[WM_WS_M] Ocurrió un error general de Kafka: {e}")
            
        ###########################################################################################
        ###########################################################################################
        ##                                      PRÁCTICA 2                                       ##
        ###########################################################################################
        ###########################################################################################
        
        tramos = MENSAJE.split('#')
        estacion_id = tramos[1]
        ubicacion = tramos[2]
        direccion = tramos[3]
        
        credencial = menu(estacion_id, ubicacion, direccion)
        
        credencial_actual = credencial
        if credencial is None:
            print("[WM_WS_M] No se ha podido conectar con Central")
            return
        
        
        # Hilo donde hace de cliente con el servidor WM_Central
        t_client = threading.Thread(target=hilo_cliente_central, args=(estacion_id, ADDR), daemon=True)
        t_client.start()
        time.sleep(1)
            
        t_server = threading.Thread(target=server, args=(IP_WS, PORT_WS, MENSAJE), daemon=True)
        t_server.start()
            
        t_ordenes = threading.Thread(target=escuchar_ordenes, args=(MENSAJE,), daemon=True)
        t_ordenes.start()

        #t_menu = threading.Thread(target=menu_monitor, daemon=True)
        #t_menu.start()


        try:
            while True:
                # Esperamos a que Central revoque la clave (con timeout para que Ctrl+C funcione)
                while not evento_revocada.wait(0.5):
                    pass
                evento_revocada.clear()

                # Vuelve a salir el menú: ALTA / BAJA / AUTENTICACIÓN / Salir
                credencial = menu(estacion_id, ubicacion, direccion)
                if credencial is None:
                    print("[WM_WS_M] Saliendo de WM_WS_M...")
                    break

                credencial_actual = credencial
                evento_reautenticar.set()   # el hilo de Central reconecta con la nueva credencial

        except KeyboardInterrupt:
            print("Cierre con Ctrl + C")

        if sock_central:
            try:
                tramo = splitear(MENSAJE)
                enviar_utf(sock_central, f"ALERT#{tramo[1]}#DESCONECTADA")
            except Exception:
                pass
            sock_central.close()

        if conn_engine:
            conn_engine.close()

        if producer_kafka:
            producer_kafka.close()

        if consumer_ordenes:
            consumer_ordenes.close()

        
    else:
        print("ERROR: Se necesitan mas argumentos: <ServerIP> <Port> <Argumentos> <IP_WS> <PORT_WS>")

if __name__ == "__main__":
    main()