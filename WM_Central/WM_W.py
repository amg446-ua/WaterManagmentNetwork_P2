import os
import requests
import sys
import time
import threading

API_KEY = os.getenv("OPENWEATHER_KEY")
API_CENTRAL = os.getenv("API_CENTRAL", "http://127.0.0.1:8000")
FICHERO = "ciudades.txt"
TIEMPO_CONSULTA = 4
estado_alertas = {}  # Estado de alerta para llevar seguimiento de cuando cambia el estado

lock_fichero = threading.RLock()

def enviar_mensajeWMW(tipo, estacion_id, detalle):
    try:
        requests.post(f"{API_CENTRAL}/wmw/mensajes", json={"tipo": tipo, "estacion_id": estacion_id, "detalle": detalle}, timeout=3)
    except Exception:
        pass

def fichero_estaciones():
    response = requests.get(f"{API_CENTRAL}/estaciones", timeout=3)
    
    response.raise_for_status()
    registradas = {e["id"] for e in response.json()}
    existe = os.path.exists(FICHERO)
    
    if existe:
        ciudades_existentes = leer_ciudades()
    else:
        ciudades_existentes = {}
        
    nuevas = [e for e in response.json() if e["id"] not in ciudades_existentes]
    
    if nuevas:
        with lock_fichero:
            with open(FICHERO, "a") as f:
                for estacion in nuevas:
                    ciudad = estacion["ubicacion"].split("-")[0]
                    f.write(f"{estacion['id']}={ciudad}\n")
                    print(f"[WM_W] Estación añadida -> {estacion['id']}={ciudad}")
    
    return registradas

def leer_ciudades():
    ciudades = {}
    
    with lock_fichero:
        with open(FICHERO) as f:
            for linea in f:
                linea = linea.strip()
                if not linea or linea.startswith("#"):
                    continue 
                estacion_id, ciudad = linea.split("=", 1)
                
                ciudades[estacion_id.strip()] = ciudad.strip()
    return ciudades

def obtener_clima(ciudad):
    url = "https://api.openweathermap.org/data/2.5/weather"
    params = {
        "q": ciudad,
        "units": "metric",
        "appid": API_KEY
    }
    
    response = requests.get(url, params=params, timeout=3)
    
    response.raise_for_status()
    data = response.json()
    
    return data["main"]["temp"], data["weather"][0]["main"]

def comprobar_alerta(temperatura, clima):
    return temperatura < 0 or clima in ("Rain", "Drizzle", "Thunderstorm")

def notificar_alerta(estacion_id, activa, motivo):
    response = requests.put(f"{API_CENTRAL}/estaciones/{estacion_id}/alerta", json={"activa": activa, "motivo": motivo}, timeout=3)
    
    if response.status_code == 404:
        print(f"[WM_W] {estacion_id} no existe en Central")
        enviar_mensajeWMW("ERROR", estacion_id, f"{estacion_id} no existe en Central")
        return
    
    response.raise_for_status()


def actualizar_clima(estacion_id, ciudad, temperatura, clima, alerta):
    try:
        requests.put(f"{API_CENTRAL}/estaciones/{estacion_id}/clima", 
                    json={"ciudad": ciudad, "temperatura": temperatura, "descripcion": clima, "alerta": alerta}, timeout=3)
    except Exception as e:
        print(f"[WM_W] No se  ha podido actualizar el clima en el envío a la API: {e}")
        
        
def atender_api():
    print("[WM_W] atender_api")
    registradas = set()
    ignoradas = set()
        
    while True:
        try:
            registradas = fichero_estaciones()
        except Exception as e:
            print(f"[WM_W] No se pudo sincronizar con la API: {e}")
        
        if not os.path.exists(FICHERO):
            time.sleep(TIEMPO_CONSULTA)
            continue
        
        ciudades = leer_ciudades()

        for estacion_id, ciudad in ciudades.items():
            if estacion_id not in registradas:
                if estacion_id not in ignoradas:
                    print(f"[WM_W] {estacion_id} no está registrada en Central")
                    enviar_mensajeWMW("ERROR", estacion_id, f"{estacion_id} no está registrada en Central")
                    ignoradas.add(estacion_id)
                continue
            try:
                temperatura, clima = obtener_clima(ciudad)
            except Exception as e:
                print(f"[WM_W] Error en la consulta {ciudad}: {e}")
                continue
                
            alerta = comprobar_alerta(temperatura, clima)
            print(f"[WM_W] {estacion_id} {ciudad}: {temperatura} C, {clima}, alerta={alerta}")
            actualizar_clima(estacion_id, ciudad, temperatura, clima, alerta)
            
            if estado_alertas.get(estacion_id, False) != alerta:
                if alerta:
                    motivo = f"{temperatura} C, {clima}"
                    asunto = "ALERTA"
                else:
                    motivo = ""
                    asunto = "CANCELACIÓN"
                try:
                    notificar_alerta(estacion_id, alerta, motivo)
                    estado_alertas[estacion_id] = alerta
                    print(f"[WM_W] Notificado a la API: {asunto} en {estacion_id}")
                except Exception as e:
                    print(f"[WM_W] No se pudo notificar a la API: {e}")
                
        time.sleep(TIEMPO_CONSULTA)

def cambiar_ciudad(estacion_id, ciudad):
    with lock_fichero:
        ciudades = leer_ciudades()
        ciudades[estacion_id] = ciudad
        with open(FICHERO, "w") as f:
            for estacion, ciudad in ciudades.items():
                f.write(f"{estacion}={ciudad}\n")

def menu():
    while(True):
        estacion_id = input("A qué estación quieres modificar la ciudad: ")
        try:
            response = requests.get(f"{API_CENTRAL}/estaciones/{estacion_id}", timeout=3)
            if response.status_code == 404:
                print(f"La estación: {estacion_id} no existe")
                enviar_mensajeWMW("ERROR", estacion_id, f"La estación: {estacion_id} no existe")
                continue
            response.raise_for_status()
        except Exception as e:
            print(f"[WM_W] No se pudo consultar la API: {e}")
            continue
        
        
        ciudad_nueva = input("Nombre de la ciudad: ").strip()

        if not ciudad_nueva:
            print("[WM_W] Ciudad vacía")
            continue
        
        try:
            obtener_clima(ciudad_nueva)
        except Exception:
            print(f"[WM_W] No existe la ciudad en OpenWeather {ciudad_nueva}")
            enviar_mensajeWMW("ERROR", estacion_id, f"No existe la ciudad en OpenWeather {ciudad_nueva}")
            continue
        
        cambiar_ciudad(estacion_id, ciudad_nueva)
        print(f"[WM_W] {estacion_id} ha cambiado a la ciudad {ciudad_nueva}")
        enviar_mensajeWMW("CAMBIO_CIUDAD", estacion_id, f"Ciudad cambiada a {ciudad_nueva}")
    
def main():
    if not API_KEY:
        sys.exit("[WM_W] No existe la api key")
            
    threading.Thread(target=menu, daemon=True).start()
    atender_api()
        
if __name__ == "__main__":
    main()  