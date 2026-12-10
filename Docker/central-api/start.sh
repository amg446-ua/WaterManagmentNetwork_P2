#!/bin/sh

echo "$CENTRAL_P12_B64" | base64 -d > /app/certs/central.p12

openssl pkcs12 -in /app/certs/central.p12 -nodes -nocerts -passin env:CONTRA -out /app/certs/key.pem
openssl pkcs12 -in /app/certs/central.p12 -nokeys -clcerts -passin env:CONTRA -out /app/certs/cert.pem

python3 -m uvicorn API_Central:app --host 0.0.0.0 --port "${PORT:-8000}" &

python3 -m uvicorn WM_Registry:app --host 0.0.0.0 --port 8443 --ssl-keyfile /app/certs/key.pem --ssl-certfile /app/certs/cert.pem &

# Panel de Central (Release 1): WM_Front arranca WM_Central vía WM_Proceso
cd /app/WM_Central
exec python3 WM_Front.py "${FRONT_PORT:-8080}" "${CENTRAL_PORT:-5000}" "${KAFKA_BROKER:-kafka:9092}"