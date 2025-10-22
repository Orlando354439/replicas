FROM python:3.10-slim AS base_image

# Establece el directorio de trabajo
WORKDIR /app

# Establece el entorno no interactivo para evitar prompts durante la instalación
ENV DEBIAN_FRONTEND=noninteractive

# Instala dependencias del sistema
RUN apt-get update && \
    apt-get -y install curl && \
    apt-get -y install unzip && \
    apt-get -y install gnupg2 && \
    apt-get -y install wget && \
    apt-get -y install build-essential

# Instala drivers de SQL Server y herramientas
RUN curl https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor > /etc/apt/trusted.gpg.d/microsoft.gpg && \
    curl https://packages.microsoft.com/config/debian/11/prod.list > /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y msodbcsql17 && \
    ACCEPT_EULA=Y apt-get install -y mssql-tools && \
    echo 'export PATH="$PATH:/opt/mssql-tools/bin"' >> ~/.bashrc && \
    apt-get install -y unixodbc-dev && \
    apt-get install -y libgssapi-krb5-2 && \
    rm -rf /var/lib/apt/lists/*

# Configura el PATH para mssql-tools
ENV PATH="$PATH:/opt/mssql-tools/bin"

# Copia el archivo requirements.txt y lo instala
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia todo el código de la aplicación
COPY . .

# Establece la variable de entorno para el puerto
ENV PORT=8001

# Expone el puerto de la aplicación
EXPOSE ${PORT}

# Comando para iniciar la aplicación
CMD ["uvicorn", "app_ingest.main:app", "--host", "0.0.0.0", "--port", "8001"]
CMD ["uvicorn", "app_ingest.main:app", "--host", "0.0.0.0", "--port", "8001"]
