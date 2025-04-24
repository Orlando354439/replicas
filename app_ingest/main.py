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
from app_ingest.modelos import (
    BigQuerySourceConfig,
    MSSQLDestinationConfig,
    DatasetReplicationConfig,
    DatasetReplicationRequest,
    SQLSourceConfig,
    SQLDestinationConfig,
    ReplicationRequest
)

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

load_dotenv()
app = FastAPI(title="Ingest API", description="API para ingest de datos")

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Endpoints para Dataset
@app.post("/dataset/replicate")
async def replicate_dataset(request: DatasetReplicationRequest):
    """
    Endpoint para replicar un dataset completo
    """
    logger.info(f"Iniciando replicación de dataset: {request}")
    try:
        ingest_dataset = IngestDataset()
        logger.info("Procesando replicación del dataset...")
        result = await ingest_dataset.process_dataset_replication(request)
        logger.info(f"Replicación de dataset completada exitosamente: {result}")
        return result
    except Exception as e:
        logger.error(f"Error en replicación de dataset: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

# Endpoints para Tables
@app.post("/tables/replicate")
async def replicate_tables(request: ReplicationRequest):
    """
    Endpoint para replicar tablas individuales
    """
    logger.info(f"Iniciando replicación de tablas: {request}")
    try:
        ingest_tables = IngestTables()
        logger.info(f"Replicando tabla {request.source.table} a {request.destination.table}")
        result = await ingest_tables.replicate(
            source_uri=request.source.uri,
            dest_uri=request.destination.uri,
            source_table=request.source.table,
            dest_table=request.destination.table,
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

if __name__ == "__main__":
    logger.info("Iniciando servidor FastAPI...")
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001) 