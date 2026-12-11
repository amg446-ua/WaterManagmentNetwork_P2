#!/bin/bash
# Uso: ./desplegar_fo.sh FO-02 8092
ID=$1; PUERTO=$2
if [ -z "$ID" ] || [ -z "$PUERTO" ]; then
    echo "Uso: $0 <ID_OPERARIO> <PUERTO>"; exit 1
fi
KAFKA=${KAFKA:-interchange.proxy.rlwy.net:36609}
docker run -d --rm --name "fo-$ID" -p ${PUERTO}:${PUERTO} wm-fo WM_FO_Frontend.py $KAFKA $ID $PUERTO
echo "Operario $ID en http://localhost:$PUERTO"
