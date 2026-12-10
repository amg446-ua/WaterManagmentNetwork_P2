#!bin/sh
java -cp "out:lib/*" API_Central &

exec python3 WM_Front.py "${PORT:-8080}" "${CENTRAL_SOCKET_PORT:-5050}" "${KAFKA_BOOTSTRAP:-broker:9092}"
