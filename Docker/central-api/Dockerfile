FROM eclipse-temurin:21-jdk

RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip openssl && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir --break-system-packages fastapi uvicorn kafka-python requests bcrypt

WORKDIR /app/WM_Central
COPY WM_Central/*.java ./src/
COPY WM_Central/lib/*.jar ./lib/
RUN javac -cp "lib/*" -d out src/*.java

COPY WM_Central/API_Central.py WM_Central/WM_Registry.py WM_Central/bd.py WM_Central/ciudades.txt ./
COPY Docker/central-api/start.sh /app/start.sh
RUN chmod +x /app/start.sh && mkdir -p /app/data /app/certs

ENV DB_PATH=/app/data/WM.db
CMD ["/app/start.sh"]