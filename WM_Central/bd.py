import os
import sqlite3
import time
DB_PATH = os.getenv("DB_PATH", "../data/WM.db")

def guardar_estacion(id_estacion, ubicacion, direccion, credencial):
    conexion = sqlite3.connect(DB_PATH)

    try:
        conexion.execute(
            "INSERT INTO aspersores (id, estado, ubicacion, direccion, credencial_hash)"
            "VALUES (?, 'DESCONECTADA', ?, ?, ?)",
            (id_estacion, ubicacion, direccion, credencial))
        
        conexion.commit()
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        conexion.close()
        
def obtener_estaciones():
    preparar_tokens()
    conexion = sqlite3.connect(DB_PATH)
    
    filas = conexion.execute("SELECT id, estado, operario_actual, ubicacion, direccion, credencial_hash, token_expira FROM aspersores").fetchall()
    conexion.close()
    
    return [{"id":fila[0], "estado":fila[1], "operario_actual":fila[2], "ubicacion":fila[3], "direccion":fila[4], "registrada": bool(fila[5]), "token": bool(fila[6]) and fila[6] > time.time()} for fila in filas]

def obtener_estacion(id_estacion):
    conexion = sqlite3.connect(DB_PATH)
    
    fila = conexion.execute("SELECT id, estado, ubicacion, direccion FROM aspersores"
                            " WHERE id = ? AND credencial_hash IS NOT NULL", (id_estacion,)).fetchone()
    conexion.close()
    if fila is None:
        return None

    return {"id": fila[0], "estado": fila[1],"ubicacion": fila[2], "direccion": fila[3]}

def obtener_credencial(id_estacion):
    conexion = sqlite3.connect(DB_PATH)
    
    fila = conexion.execute("SELECT credencial_hash FROM aspersores WHERE id = ?", (id_estacion,)).fetchone()
    conexion.close()
    
    if fila is None:
        return None
    
    return fila[0]

def borrar_estacion(id_estacion):
    conexion = sqlite3.connect(DB_PATH)
    
    conexion.execute("DELETE FROM aspersores WHERE id = ?", (id_estacion,))
    conexion.commit()
    conexion.close()


def obtener_operarios():
    conexion = sqlite3.connect(DB_PATH)
    filas = conexion.execute(
        "SELECT o.id, o.nombre, a.id "
        "FROM operarios o LEFT JOIN aspersores a ON a.operario_actual = o.id").fetchall()
    conexion.close()
    return [{"id": f[0], "nombre": f[1], "estado": "REGANDO" if f[2] else "LIBRE", "estacion_actual": f[2]} for f in filas]


def obtener_riegos():
    conexion = sqlite3.connect(DB_PATH)
    filas = conexion.execute("SELECT id, operario_actual, caudal_actual, volumen_actual FROM aspersores WHERE estado = ?",  ("REGANDO",)).fetchall()
    conexion.close()
    
    return [{"estacion": f[0], "operario": f[1], "caudal_actual": f[2], "volumen_actual": f[3]} for f in filas]

# CLIMA
def obtener_clima():
    conexion = sqlite3.connect(DB_PATH)
    filas = conexion.execute("SELECT id, ciudad, descripcion, alerta, temperatura FROM clima").fetchall()
    conexion.close()
    
    return [{"id": fila[0], "ciudad": fila[1], "descripcion": fila[2], "alerta": bool(fila[3]), "temperatura": fila[4]} for fila in filas]

def guardar_clima(id, ciudad, descripcion, alerta, temperatura):
    conexion = sqlite3.connect(DB_PATH, timeout=10)
    
    conexion.execute("INSERT OR REPLACE INTO clima (id, ciudad, descripcion, alerta, temperatura) VALUES (?, ?, ?, ?, ?)",
                    (id, ciudad, descripcion, alerta, temperatura))
    conexion.commit()
    conexion.close()
    
def guardar_mensaje_wmw(tipo, estacion_id, detalle):
    conexion = sqlite3.connect(DB_PATH, timeout=10)
    conexion.execute("INSERT INTO wmw_mensajes (tipo, estacion_id, detalle) VALUES (?, ?, ?)", (tipo, estacion_id, detalle))
    conexion.commit()
    conexion.close()
    
def obtener_errores_central(limite=50):
    conexion = sqlite3.connect(DB_PATH)
    
    filas = conexion.execute("SELECT id, fecha, tipo, accion, resultado, origen, estacion_id, operario_id, ip, detalle FROM auditoria WHERE resultado = 'ERROR' ORDER BY id DESC LIMIT ?", (limite,)).fetchall()

    conexion.close()
    
    return [{"id": f[0], "fecha": f[1], "tipo": f[2], "accion": f[3], "resultado": f[4], "origen": f[5], "estacion_id": f[6], "operario_id": f[7], "ip": f[8], "detalle": f[9],} for f in filas]

def obtener_mensajes_wmw(limite=50):
    conexion = sqlite3.connect(DB_PATH)
    
    filas = conexion.execute("SELECT id, fecha, tipo, estacion_id, detalle FROM wmw_mensajes ORDER BY id DESC LIMIT ?", (limite,)).fetchall()

    conexion.close()
    
    return [{"id": fila[0], "fecha": fila[1], "tipo": fila[2], "estacion_id": fila[3], "detalle": fila[4]} for fila in filas]


def obtener_auditoria(limite=50):
    conexion = sqlite3.connect(DB_PATH)
    
    filas = conexion.execute("SELECT id, fecha, tipo, accion, resultado, origen, estacion_id, operario_id, ip, detalle FROM auditoria ORDER BY id DESC LIMIT ?", (limite,)).fetchall()

    conexion.close()
    
    return [{"id": f[0], "fecha": f[1], "tipo": f[2], "accion": f[3], "resultado": f[4], "origen": f[5], "estacion_id": f[6], "operario_id": f[7], "ip": f[8], "detalle": f[9]} for f in filas]

def preparar_tokens():
    conexion = sqlite3.connect(DB_PATH)
    columnas = [f[1] for f in conexion.execute("PRAGMA table_info(aspersores)").fetchall()]
    if columnas:  # la tabla existe
        if "token_hash" not in columnas:
            conexion.execute("ALTER TABLE aspersores ADD COLUMN token_hash TEXT")
        if "token_expira" not in columnas:
            conexion.execute("ALTER TABLE aspersores ADD COLUMN token_expira INTEGER")
        conexion.commit()
    conexion.close()

def guardar_token(id_estacion, token_hash, expira):
    preparar_tokens()
    conexion = sqlite3.connect(DB_PATH)
    conexion.execute("UPDATE aspersores SET token_hash = ?, token_expira = ? WHERE id = ?",
                    (token_hash, expira, id_estacion))
    conexion.commit()
    conexion.close()
