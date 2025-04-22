from fastapi import FastAPI, HTTPException, Depends, status, Query, UploadFile, File
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Dict, Optional, Literal, Union, Any
import logging
import os
from dotenv import load_dotenv
import shutil
import asyncio

# Importar la función del nuevo servicio en lugar de ingest_logic
from app_ingest_tables.modelos import Modelo
from app_ingest_tables.ingestr import IngestService
from google.cloud import bigquery
from urllib.parse import urlparse, parse_qs
import pandas as pd
import io
from app_ingest_tables.Server_Queries import Queries
# Cargar variables de entorno
load_dotenv()
app = FastAPI()
# Modelos para cada tipo de base de datos de origen

class ReplicationConfig(BaseModel):
    Source: Modelo.BigQuerySourceConfig
    Destination: Modelo.MSSQLDestinationConfig
    schema_naming: str = "direct"
    yes: bool = True  # Para confirmar automáticamente operaciones no interactivas


class BatchReplicationRequest(BaseModel):
    replications: List[ReplicationConfig]
    #dataset_replications: List[DatasetReplicationConfig]


@app.post("/batch-replicate")
async def batch_replicate(request: BatchReplicationRequest):
    """
    Ejecuta múltiples réplicas en paralelo.
    """
    # Procesar la replicación
    formatted_results = []
    
    #Creación de tabla de destino

    # Crear una tarea asíncrona para cada replicación
    try:
        # Procesar directamente cada replicación
        result = await IngestService.process_replication(request.dict())
        
        # Verificar la estructura del resultado
        if isinstance(result, tuple) and len(result) == 2:
            success, log = result
            formatted_results.append({
                "status": "success" if success else "error",
                "details": log
            })
        else:
            # Si no tiene el formato esperado
            formatted_results.append({
                "status": "error",
                "details": f"Formato de respuesta inesperado: {result}"
            })
    except Exception as e:
        # Capturar cualquier error durante el proceso
        formatted_results.append({
            "status": "error",
            "details": f"Error al realizar la replicación: {str(e)}"
        })
    
    return {"results": formatted_results}

"""Obtención de tablas y replica de un dataset origen y destino aún en proceso"""




