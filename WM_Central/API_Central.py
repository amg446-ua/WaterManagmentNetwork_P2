from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import os
import bd
from kafka import KafkaProducer

app = FastAPI(
    title="API consultas de información",
    version="0.1.0"
)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "interchange.proxy.rlwy.net:36609")
producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, api_version=(2, 8, 0))
# DB_PATH = os.getenv("DB_PATH", "registry.db")

class Alerta(BaseModel):
    activa: bool
    motivo: str = ""

@app.get("/")
def inicio():
    return {"message": "Validación de las estaciones de riego"}
    
@app.get("/estaciones")
def get_estaciones():
    return bd.obtener_estaciones()

@app.get("/estaciones/{estacion_id}")
def get_estacion(estacion_id):
    estacion = bd.obtener_estacion(estacion_id)
    
    if estacion is None:
        raise HTTPException(status_code=404, detail="Estación no encontrada")

    return estacion

@app.get("/operarios")
def get_operarios():
    return bd.obtener_operarios()

@app.get("/riegos")
def get_riegos():
    return bd.obtener_riegos()

def publicar_alerta(estacion_id, activa, motivo):
    if activa:
        accion = "ALERTA"
    else:
        accion = "CANCELAR"
    motivo = motivo.replace("#", " ")
    mensaje = f"{estacion_id}#{accion}#{motivo}"
    producer.send("alertas-clima", key=estacion_id.encode(), value=mensaje.encode())
    producer.flush()

@app.put("/estaciones/{estacion_id}/alerta")
def notificar_alerta(estacion_id: str, alerta: Alerta):
    if bd.obtener_estacion(estacion_id) is None:
        raise HTTPException(status_code=404, detail="Estación no encontrada")
    
    if alerta.activa:
        alert = "ACTIVA"
    else:
        alert = "CANCELADA"
    try:
        publicar_alerta(estacion_id, alerta.activa, alerta.motivo)
    except Exception:
        raise HTTPException(status_code=503, detail="No se pudo avisar a Central")
    
    return {"estacion": estacion_id, "alerta": alerta.activa}


class Clima(BaseModel):
    ciudad: str
    temperatura: float
    descripcion: str
    alerta: bool

@app.get("/clima")
def obtener_clima():
    return bd.obtener_clima()

@app.put("/estaciones/{estacion_id}/clima")
def guardar_clima(estacion_id, datos: Clima):
    if bd.obtener_estacion(estacion_id) is None:
        raise HTTPException(status_code=404, detail=f"Estación con id {estacion_id} no encontrada")
    bd.guardar_clima(estacion_id, datos.ciudad, datos.descripcion, datos.alerta, datos.temperatura)
    return {"estacion": estacion_id}


class MensajeWMW(BaseModel):
    tipo: str
    estacion_id: str = ""
    detalle: str

@app.post("/wmw/mensajes")
def post_mensajes_wmw(mensaje: MensajeWMW):
    bd.guardar_mensaje_wmw(mensaje.tipo, mensaje.estacion_id, mensaje.detalle)
    return {"ok": True}

@app.get("/errores")
def get_errores_central(limite: int = 50):
    return bd.obtener_errores_central(min(limite, 500))

@app.get("/wmw/mensajes")
def get_mensajes_wmw(limite: int = 50):
    return bd.obtener_mensajes_wmw(min(limite, 500))

@app.get("/auditoria")
def get_mensajes_auditoria(limite: int = 50):
    return bd.obtener_auditoria(min(limite, 500))