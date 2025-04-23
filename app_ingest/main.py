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
    try:
        ingest_dataset = IngestDataset()
        result = await ingest_dataset.process_dataset_replication(request)
        return result
    except Exception as e:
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
    try:
        ingest_tables = IngestTables()
        result = await ingest_tables.replicate(
            source_uri=request.source.uri,
            dest_uri=request.destination.uri,
            source_table=request.source.table,
            dest_table=request.destination.table,
            schema_naming=request.schema_naming
        )
        return result
    except Exception as e:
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
    try:
        replicate_service = ReplicateService()
        result = await replicate_service.replicate(
            source_uri=request.source.uri,
            dest_uri=request.destination.uri,
            source_table=request.source.table,
            dest_table=request.destination.table,
            schema_naming=request.schema_naming
        )
        return result
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000) 