FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir requests

COPY WM_Central/WM_W.py WM_Central/ciudades.txt ./

ENTRYPOINT ["python3", "WM_W.py"]