const express = require("express");
const path = require("path");

const app = express();

const host = "localhost";
const port = process.env.PORT || 8888;
const API_URL = process.env.API_URL || "http://localhost:8000";

// Sirve los ficheros de public/ (index.html, JS, CSS)
app.use(express.static(path.join(__dirname, "public")));

// Reenvía a la API: GET /api/estaciones -> GET {API_URL}/estaciones
app.get("/api/estaciones", async (req, res) => {
    try {
        const respuesta = await fetch(`${API_URL}/estaciones`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    } catch (e) {
        res.status(502).json({ error: "No se puede contactar con API_Central" });
    }
});

app.get("/api/operarios", async (req, res) => {
    try{
        const respuesta = await fetch(`${API_URL}/operarios`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    }catch(e){
        res.status(502).json({error: "No se puede contactar con API_Central"});
    }
});

app.get("/api/clima", async (req, res) => {
    try{
        const respuesta = await fetch(`${API_URL}/clima`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    }catch(e){
        res.status(502).json({error: "No se puede contactar con API_Central"});
    }
});

app.get("/api/riegos", async (req, res) => {
    try{
        const respuesta = await fetch(`${API_URL}/riegos`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    }catch(e){
        res.status(502).json({error: "No se puede contactar con API_Central"});
    }
});

app.get("/api/auditoria", async (req, res) => {
    const limite = req.query.limite || 50;
    try {
        const respuesta = await fetch(`${API_URL}/auditoria?limite=${limite}`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    } catch (e) {
        res.status(502).json({ error: "No se puede contactar con API_Central" });
    }
});

app.get("/api/errores", async (req, res) => {
    const limite = req.query.limite || 50;
    try {
        const respuesta = await fetch(`${API_URL}/errores?limite=${limite}`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    } catch (e) {
        res.status(502).json({ error: "No se puede contactar con API_Central" });
    }
});

app.get("/api/wmw/mensajes", async (req, res) => {
    const limite = req.query.limite || 50;
    try {
        const respuesta = await fetch(`${API_URL}/wmw/mensajes?limite=${limite}`);
        const datos = await respuesta.json();
        res.status(respuesta.status).json(datos);
    } catch (e) {
        res.status(502).json({ error: "No se puede contactar con API_Central" });
    }
});

app.listen(port, host, () => {
    console.log(`Servidor escuchando http://${host}:${port} (API: ${API_URL})`);
});