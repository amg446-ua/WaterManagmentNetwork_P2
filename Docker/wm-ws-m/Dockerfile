FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir kafka-python-ng requests cryptography

WORKDIR /app

COPY WM_WS/WM_WS_M.py WM_WS/crypto.py ./
COPY certs/cert.pem /certs/cert.pem

ENV REGISTRY_URL=https://turntable.proxy.rlwy.net:30005

WORKDIR /data

ENTRYPOINT ["python3", "/app/WM_WS_M.py"]