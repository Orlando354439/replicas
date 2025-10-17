from fastapi import FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
import logging
import os
from dotenv import load_dotenv
from app_ingest.ingest_tables import IngestTables
from app_ingest.modelos import ReplicationRequest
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


if __name__ == "__main__":
    logger.info("Iniciando servidor FastAPI...")
    import uvicorn
    port = int(os.getenv("PORT", 8080))
    uvicorn.run(app, host="0.0.0.0", port=port) 

