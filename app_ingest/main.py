from fastapi import FastAPI, HTTPException, status, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
import logging
import os
from dotenv import load_dotenv
from app_ingest.ingest_replicate import ReplicateService
from app_ingest.ingest_dataset import IngestDataset
from app_ingest.ingest_tables import IngestTables
import pandas as pd
import csv
from app_ingest.modelos import (
    BigQuerySourceConfig,
    MSSQLDestinationConfig,
    DatasetReplicationConfig,
    DatasetReplicationRequest,
    SQLSourceConfig,
    SQLDestinationConfig,
    ReplicationRequest,
    CSVSourceConfig
)
from google.cloud import secretmanager

# Cargar variables de entorno
load_dotenv()

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


app = FastAPI(title="Ingest API", description="API para ingest de datos")

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def get_secret(secret_id: str) -> str:
    """
    Obtiene un secreto de Secret Manager.
    
    Args:
        secret_id: ID del secreto en formato 'projects/{project_id}/secrets/{secret_id}/versions/{version}'
        
    Returns:
        str: Contenido del secreto
    """
    try:
        client = secretmanager.SecretManagerServiceClient()
        response = client.access_secret_version(request={"name": secret_id})
        return response.payload.data.decode("UTF-8")
    except Exception as e:
        logger.error(f"Error al obtener el secreto: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error al obtener el secreto: {str(e)}"
        )

# Endpoints para Dataset
@app.post("/dataset/replicate")
async def replicate_dataset(request: DatasetReplicationRequest):
    """
    Endpoint para replicar un dataset completo
    """
    logger.info(f"Iniciando replicación de dataset")
    try:
        # Validar que el request no sea nulo
        ingest_dataset = IngestDataset()
        logger.info(f"Procesando replicación del dataset {request.dataset}")
        result = await ingest_dataset.process_dataset_replication(
            dataset_id=request.dataset,
            schema_naming=request.schema_naming,
            csv_file=request.csv_file,
            yes=request.yes
        )
        logger.info(f"Replicación de dataset completada exitosamente: {result}")
        return result
    except Exception as e:
        logger.error(f"Error en replicación de dataset: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

"""
Se pude crear un endpoint difermte para pdoer replicas la cantidad de tablas que se requieran sin necesidad de crear un endpoint por cada tabla o replicar un dataset completo.

O podemos darle la opción de replicar un 'dataset' completo, pero este dataset puede ser un archivo .csv.
"""


# Endpoints para Tables
@app.post("/tables/replicate")
async def replicate_tables(request: ReplicationRequest):
    """
    Endpoint para replicación de tablas individuales de BigQuery a SQL Server.
    
    Este endpoint permite replicar una tabla específica desde BigQuery a SQL Server, con las siguientes características:
    - Especificación completa del origen (proyecto, dataset y tabla en BigQuery)
    - Especificación del destino (servidor, base de datos y tabla en SQL Server)
    - Opción de usar una tabla de referencia para la estructura
    - Control sobre la estrategia de nombrado del esquema
    
    Args:
        request (ReplicationRequest): Objeto que contiene:
            - source_project: Proyecto de BigQuery origen
            - source_dataset: Dataset de BigQuery origen
            - source_table: Nombre de la tabla origen
            - dest_server: Nombre del servidor SQL Server destino
            - dest_database: Nombre de la base de datos SQL Server destino
            - dest_table: Nombre de la tabla destino (incluyendo esquema)
            - reference_table: (Opcional) Tabla de referencia en SQL Server
            - schema_naming: Estrategia de nombrado (por defecto "direct")
    
    Returns:
        dict: Resultado de la operación con:
            - success: bool indicando si la operación fue exitosa
            - message: Mensaje descriptivo del resultado
            - details: Detalles adicionales de la operación
    
    Raises:
        HTTPException: Si ocurre algún error durante la replicación
    
    Example:
        ```json
        {
            "source_project": "mi-proyecto-bq",
            "source_dataset": "mi_dataset",
            "source_table": "mi_tabla",
            "dest_server": "mi-servidor-sql",
            "dest_database": "mi-base-datos",
            "dest_table": "dbo.mi_tabla_destino",
            "reference_table": "dbo.tabla_referencia",
            "schema_naming": "direct"
        }
        ```
    """
    logger.info(f"Iniciando replicación de tablas: {request}")
    try:
        ingest_tables = IngestTables()
        logger.info(f"Replicando tabla {request.source_project}.{request.source_dataset}.{request.source_table} a {request.dest_database}.{request.dest_table}")
        result = await ingest_tables.replicate(
            source_project=request.source_project,
            source_dataset=request.source_dataset,
            source_table=request.source_table,
            dest_server=request.dest_server,
            dest_database=request.dest_database,
            dest_table=request.dest_table,
            reference_table=request.reference_table,
            schema_naming=request.schema_naming
        )

        logger.info(f"Replicación de tablas completada exitosamente: {result}")
        return result
    except Exception as e:
        logger.error(f"Error en replicación de tablas: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

# Endpoints para Replicate
@app.post("/sql/replicate")
async def replicate_sql(request: ReplicationRequest):
    """
    Endpoint para replicar tablas SQL a SQL
    """
    logger.info(f"Iniciando replicación SQL: {request}")
    try:
        # Obtener credenciales de Secret Manager
        if request.source.credentials_path.startswith('projects/'):
            request.source.credentials_path = get_secret(request.source.credentials_path)
        
        # Obtener contraseña de SQL Server de Secret Manager
        if request.destination.Password.startswith('projects/'):
            request.destination.Password = get_secret(request.destination.Password)
        
        replicate_service = ReplicateService()
        logger.info(f"Replicando tabla SQL {request.source.table} a {request.destination.table}")
        result = await replicate_service.replicate(
            source_uri=request.source.uri,
            dest_uri=request.destination.uri,
            source_table=request.source.table,
            dest_table=request.destination.table,
            schema_naming=request.schema_naming
        )
        logger.info(f"Replicación SQL completada exitosamente: {result}")
        return result
    except Exception as e:
        logger.error(f"Error en replicación SQL: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

@app.post("/csv/replicate")
async def replicate_csv(request: CSVSourceConfig):
    """
    Endpoint para replicar tablas CSV a SQL
    """
    logger.info(f"Iniciando replicación CSV: {request}")

    try:


        csvfile = os.path.join("/opt/csvfile", request.path)
        if not os.path.exists(csvfile):
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Archivo CSV no encontrado: {csvfile}"
        )
        logger.info(f"Archivo CSV encontrado: {csvfile}")
        
        datacsv = pd.read_csv(csvfile)
        for idx, row in datacsv.iterrows():
            
            logger.info(f"Archivo CSV leído exitosamente: {row}")
            ingest_tables = IngestTables()

            result = await ingest_tables.replicate(
                source_table=row['source_table'],
                dest_table=row['dest_table'],
                schema_naming=row['schema_naming']
            )

        return result
    except Exception as e:
        logger.error(f"Error al procesar el archivo CSV: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error al procesar el archivo CSV: {str(e)}"
        )
    

if __name__ == "__main__":
    logger.info("Iniciando servidor FastAPI...")
    import uvicorn
    port = int(os.getenv("PORT", 8080))
    uvicorn.run(app, host="0.0.0.0", port=port) 

