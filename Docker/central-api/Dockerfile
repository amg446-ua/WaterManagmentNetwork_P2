FROM eclipse-temurin:21-jdk

RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip openssl && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir --break-system-packages fastapi uvicorn kafka-python requests bcrypt flask

WORKDIR /app/WM_Central
COPY WM_Central/*.java ./src/
COPY WM_Central/lib/*.jar ./lib/
RUN javac -cp "lib/*" -d out src/*.java

COPY WM_Central/API_Central.py WM_Central/WM_Registry.py WM_Central/bd.py WM_Central/ciudades.txt ./
# Panel de Central (Release 1)
COPY WM_Central/WM_Front.py WM_Central/WM_Proceso.py WM_Central/index.html ./

COPY Docker/central-api/start.sh /app/start.sh
RUN chmod +x /app/start.sh && mkdir -p /app/data /app/certs && ln -s /app/data /app/WM_Central/data

ENV DB_PATH=/app/data/WM.db
ENV PYTHONUNBUFFERED=1
CMD ["/app/start.sh"]