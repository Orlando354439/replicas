FROM python:3.10-slim

WORKDIR /app

# Instalar dependencias del sistema y el driver ODBC
RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    gnupg2 \
    && curl https://packages.microsoft.com/keys/microsoft.asc | apt-key add - \
    && curl https://packages.microsoft.com/config/debian/11/prod.list > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y \
    unixodbc \
    unixodbc-dev \
    msodbcsql17 \
    mssql-tools \
    && rm -rf /var/lib/apt/lists/*

# Copiar requirements.txt
COPY requirements.txt .

# NOTA: En entornos de producción, es mejor montar las credenciales como volumen
# o usar variables de entorno en lugar de incluirlas en la imagen
# COPY ./credentials/*.json /app/credentials/

# Instalar dependencias de Python
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install ingestr==0.13.20

# Crear directorios necesarios
RUN mkdir -p /app/app_ingest
RUN mkdir -p /opt/credentials

# Copiar solo los archivos necesarios
COPY app_ingest/ /app/app_ingest/

# El archivo .env es opcional, se puede montar como volumen en docker-compose
# COPY .env /app/

# Exponer el puerto de la aplicación (Cloud Run usará la variable PORT)
ENV PORT=8001
EXPOSE ${PORT}

# Comando para iniciar la aplicación
CMD exec uvicorn app_ingest.main:app --host 0.0.0.0 --port ${PORT} 