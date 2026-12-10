const https = require("https")
const express = require("express");
const fs = require("fs");
const bodyParser = require("body-parser");
const path = require("path");

const port = process.env.PORT || 8888;
const API_HOST = process.env.API_HOST || "localhost";
const API_PORT = process.env.API_PORT || 8000;

function llamarAPI(ruta) {
    return new Promise((resolve, reject) => {
        const options = {
            hostname: API_HOST,
            port: API_PORT,
            path: ruta,
            method: "GET",
            ca: process.env.CA_FILE ? fs.readFileSync(process.env.CA_FILE) : undefined,
        };
        let cuerpo = "";
        const req = https.request(options, res => {
            console.log(`statusCode: ${res.statusCode}`)
            res.on('data', d => {
                cuerpo += d;
            });
            res.on("end", () => {
                try{
                    resolve(JSON.parse(cuerpo));
                }catch(error){
                    reject(error);
                }
            });
        });

        req.on(`error`, error => {
            reject(error);
        });

        req.end()
    });
}

//llamarAPI("/estaciones").then(datos => console.log(datos));

const appSD = express();
appSD.use(bodyParser.json());
appSD.use(express.static(path.join(__dirname, "public")));

appSD.get("/api/estaciones", async (req, res) => {
    try{
        const datos = await llamarAPI("/estaciones");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/operarios", async (req, res) => {
    try{
        const datos = await llamarAPI("/operarios");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/riegos", async (req, res) => {
    try{
        const datos = await llamarAPI("/riegos");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/clima", async (req, res) => {
    try{
        const datos = await llamarAPI("/clima");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/errores", async (req, res) => {
    try{
        const datos = await llamarAPI("/errores?limite=15");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/wmw/mensajes", async (req, res) => {
    try{
        const datos = await llamarAPI("/wmw/mensajes?limite=15");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

appSD.get("/api/auditoria", async (req, res) => {
    try{
        const datos = await llamarAPI("/auditoria?limite=15");
        res.json(datos);
    }catch(error){
        res.status(502).json({error: "No se pudo consultar API_Central"});
    }
    
})

if (process.env.KEY_FILE && process.env.CERT_FILE) {
    https.createServer({
        key: fs.readFileSync(process.env.KEY_FILE),
        cert: fs.readFileSync(process.env.CERT_FILE),
    }, appSD).listen(port, () => {
        console.log("https server listening: " + port);
    });
} else {
    appSD.listen(port, () => {
        console.log("http server listening: " + port);
    });
}

