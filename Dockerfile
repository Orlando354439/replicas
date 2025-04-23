FROM python:3.10-slim

WORKDIR /app

# Instalar dependencias del sistema
RUN apt-get update && apt-get install -y \
    build-essential \
    unixodbc-dev \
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

# Copiar solo los archivos necesarios
COPY app_ingest/ /app/app_ingest/

# El archivo .env es opcional, se puede montar como volumen en docker-compose
# COPY .env /app/

# Exponer el puerto de la aplicación
EXPOSE 8000

# Comando para iniciar la aplicación
CMD ["uvicorn", "app_ingest.main:app", "--host", "0.0.0.0", "--port", "8000"] 