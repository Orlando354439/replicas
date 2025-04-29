FROM python:3.10-slim AS base_image

# Establece el directorio de trabajo
WORKDIR /app

# Establece el entorno no interactivo para evitar prompts durante la instalación
ENV DEBIAN_FRONTEND=noninteractive

# Instala dependencias del sistema
RUN apt-get update && \
    apt-get -y install unzip && \
    apt-get -y install curl && \
    apt-get -y install gnupg && \
    apt-get -y install wget && \
    apt-get -y install build-essential

# Instala drivers de SQL Server y herramientas
RUN curl https://packages.microsoft.com/keys/microsoft.asc | apt-key add - && \
    curl https://packages.microsoft.com/config/debian/11/prod.list > /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y msodbcsql18 && \
    ACCEPT_EULA=Y apt-get install -y mssql-tools18 && \
    echo 'export PATH="$PATH:/opt/mssql-tools18/bin"' >> ~/.bashrc && \
    apt-get install -y unixodbc-dev && \
    apt-get install -y libgssapi-krb5-2 && \
    rm -rf /var/lib/apt/lists/*

# Configura el PATH para mssql-tools
ENV PATH="$PATH:/opt/mssql-tools18/bin"

# Copia el archivo requirements.txt y lo instala
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia el código de la aplicación
COPY app_ingest/ /app/app_ingest/

# Establece la variable de entorno para el puerto
ENV PORT=8080

# Expone el puerto de la aplicación
EXPOSE ${PORT}

# Comando para iniciar la aplicación
CMD ["uvicorn", "app_ingest.main:app", "--host", "0.0.0.0", "--port", "8080"]
