FROM apache/airflow:2.10.5-python3.11

USER root

# Instalar dependencias del sistema
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        default-libmysqlclient-dev \
        libffi-dev \
        libpq-dev \
        git \
        curl \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Crear directorios de Airflow
RUN mkdir -p /opt/airflow/dags /opt/airflow/logs /opt/airflow/plugins /opt/airflow/data

# Cambiar al usuario airflow ANTES de instalar paquetes Python
USER airflow

# Copiar requirements.txt e instalar dependencias de Python
COPY --chown=airflow:root requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copiar los DAGs
COPY --chown=airflow:root dags/ /opt/airflow/dags/

WORKDIR /opt/airflow
CMD ["bash"]
