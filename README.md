# WaterManagmentNetwork_P2
Sistema distribuido de gestión de riego. Esta release añade seguridad
(HTTPS, sockets TLS, tokens caducables, cifrado AES, auditoría) y una API REST
que alimenta al Front.

| Carpeta | Componente | Tecnología |
| --- | --- | --- |
| `WM_Central/` | WM_Central, WM_Registry, API_Central, WM_W | Java, Python (FastAPI), Kafka |
| `WM_WS/` | WM_WS_M (Monitor) y WM_WS_E (Engine) | Python |
| `WM_FO/` | Operadores | Python |
| `WM_Frontend/` | Front | Node.js |
| `Docker/` | Dockerfiles de los componentes del laboratorio | Docker |
| `certs/` | Certificado público `cert.pem` | |
| `prompts/` | Consultas a la IA | |

## Despliegue

**Railway** Central, API_Central, Registry y Front

**Laboratorio** 


## Variables de entorno

**CONTRA** Contraseña del almacén de claves de Central 
**TOKEN_TTL_SEGUNDOS**`  Duración del token 
**PORT**, **CENTRAL_PORT**  Puertos de la API y de Central 
**DB_PATH** Ruta de la base de datos 
**OPENWEATHER_KEY** Clave de OpenWeather (WM_W) 
**API_CENTRA**  Dirección de la API (WM_W) 
**REGISTRY_URL** Dirección del Registry (Monitor) 

## Documentación

La memoria incluye pruebas, capturas y limitaciones conocidas.
Las consultas a la IA están en prompts/