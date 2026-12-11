#!/bin/bash
# Uso: ./desplegar_ws.sh WS-07 Zaragoza 7
# Monitor: menú en esta terminal. Engine: en segundo plano (docker attach engine-<ID> para usar su menú).
ID=$1; CIUDAD=$2; N=$3
if [ -z "$ID" ] || [ -z "$CIUDAD" ] || [ -z "$N" ]; then
    echo "Uso: $0 <ID_ESTACION> <CIUDAD> <NUMERO_CALLE>"; exit 1
fi
CENTRAL_HOST=${CENTRAL_HOST:-shortline.proxy.rlwy.net}
CENTRAL_PORT=${CENTRAL_PORT:-28009}
KAFKA=${KAFKA:-interchange.proxy.rlwy.net:36609}
REGISTRY_URL=${REGISTRY_URL:-https://turntable.proxy.rlwy.net:30005}

# Engine: espera a que el Monitor esté en marcha y se une a su red
(
    until [ "$(docker inspect -f '{{.State.Running}}' monitor-$ID 2>/dev/null)" = "true" ]; do sleep 1; done
    docker run -dit --rm --name engine-$ID --network container:monitor-$ID wm-ws-e localhost 6000 >/dev/null
) &

# Monitor: en primer plano para poder usar su menú
docker run -it --rm --name monitor-$ID -v wm-creds-$ID:/data -e REGISTRY_URL=$REGISTRY_URL -e CORROMPER_CLAVE \
    wm-ws-m $CENTRAL_HOST $CENTRAL_PORT "REGISTRO#${ID}#${CIUDAD}-Calle-${N}-03690#Calle ${N}" 0.0.0.0 6000 $KAFKA

# Al salir del Monitor, paramos también su Engine (evita contenedores huérfanos)
docker stop engine-$ID >/dev/null 2>&1
