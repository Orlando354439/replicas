from fastapi import FastAPI, HTTPException, Depends, status, Query, UploadFile, File
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Dict, Optional, Literal, Union, Any
import logging
import os
from dotenv import load_dotenv
import shutil
load_dotenv()
app = FastAPI()
# Modelos para cada tip
# Importar la función del nuevo servicio en lugar de ingest_logic
from app_ingest_dataset.modelos import Modelo
import asyncio
from app_ingest_dataset.ingestdataset import IngestDataset
from app_ingest_tables.ingestr import IngestService
from google.cloud import bigquery
from urllib.parse import urlparse, parse_qs
from app_ingest_dataset.Datasets.ObtainTables import Autenticador_Credencial as Autenticador
from app_ingest_dataset.ingestdataset import IngestDataset
import pandas as pd
import io

class DatasetReplicationConfig(BaseModel):
    Source: Modelo.BigQuerySourceConfig
    Destination: Modelo.MSSQLDestinationConfig
    schema_naming: str = "direct"
    yes: bool = True  # Para confirmar automáticamente operaciones no interactivas

class DatasetReplicationRequest(BaseModel):
    dataset_replications: List[DatasetReplicationConfig]

async def obtain_datasets_tables(request: DatasetReplicationRequest) -> list:
    """
    Obtiene la lista de tablas en el dataset de origen especificado.
    """
    
    try:

        
        # Verificar que exista al menos una configuración de dataset
        if not request.dataset_replications or len(request.dataset_replications) == 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="No se ha proporcionado ninguna configuración de dataset en la solicitud"
            )
            
        # Normalizar los datos según el tipo de origen
        if request.dataset_replications[0].Source.type == "bigquery":
            datos_normalizados = {
                'type': request.dataset_replications[0].Source.type,
                'ProjectId': request.dataset_replications[0].Source.ProjectId,
                'Dataset': request.dataset_replications[0].Source.Dataset,
                'credentials_path': request.dataset_replications[0].Source.credentials_path,
                'location': request.dataset_replications[0].Source.location
            }
            autenticador = Autenticador(datos_normalizados)
            tablas = autenticador.BQ_Autenticador()
            return tablas

        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Origen '{request.dataset_replications[0].Source.type}' no soportado para obtener tablas"
            )
    except Exception as e:
        if isinstance(e, HTTPException):
            raise e
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error al obtener tablas del dataset: {str(e)}"
        )

    """
    Obtiene las tablas de un dataset origen y replica el dataset destino.
    """

async def batch_dataset_replicate(request: DatasetReplicationRequest):
    """
    Obtiene las tablas de múltiples datasets origen y replica todas al dataset destino en paralelo.
    """
    
    try:
        
        # Verificar que exista al menos una configuración de dataset
        if not request.dataset_replications or len(request.dataset_replications) == 0:
            return {"error": "No se ha proporcionado ninguna configuración de dataset en la solicitud"}
            
        # Crear tareas para cada dataset
        tasks = []
        formatted_results = []
        
        # Validar y crear tareas para cada dataset
        for i, dataset_config in enumerate(request.dataset_replications):
            task = asyncio.create_task(process_dataset_replication(i, dataset_config))
            tasks.append(task)
        
        # Ejecutar todas las tareas en paralelo
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Procesar resultados
            for result in results:
                if isinstance(result, Exception):
                    formatted_results.append({
                        "status": "error",
                        "details": str(result)
                    })
                else:
                    formatted_results.append(result)
        
        return {"results": formatted_results}
        
    except Exception as e:
        return {"error": f"Error general: {str(e)}"}

async def process_dataset_replication(index: int, dataset_config: DatasetReplicationConfig):
    """
    Procesa la replicación de un dataset completo de forma asíncrona.
    """
    try:
        # Obtener tablas del dataset de origen
        tablas = await obtain_datasets_tables(DatasetReplicationRequest(dataset_replications=[dataset_config]))
        print(f"tablas: {tablas}")
        if not tablas:
            return {
                "dataset_index": index,
                "status": "warning",
                "details": "No se encontraron tablas para replicar en el dataset de origen."
            }
        
        # Ejecutar la replicación para todas las tablas
        source_config = dataset_config.Source.dict()
        dest_config = dataset_config.Destination.dict()
        
        # Configurar parámetros adicionales
        schema_naming = dataset_config.schema_naming if hasattr(dataset_config, "schema_naming") else "direct"
        yes = dataset_config.yes if hasattr(dataset_config, "yes") else True
        # Ejecutar replicación de todas las tablas
        tablas_results = await IngestDataset.run_dataset_replication(
            source_config, 
            dest_config, 
            tablas, 
            schema_naming,
            yes
        )
        
        # Devolver resultados
        return {
            "dataset_index": index,
            "dataset_name": source_config.get("Dataset") or source_config.get("Database"),
            "status": "success",
            "tables_replicated": len(tablas),
            "tables_results": tablas_results
        }
        
    except Exception as e:
        return {
            "dataset_index": index,
            "status": "error",
            "details": f"Error en la replicación del dataset: {str(e)}"
        }

@app.post("/batch-dataset-replicate")
async def api_batch_dataset_replicate(request: DatasetReplicationRequest):
    """
    Endpoint para replicar todas las tablas de un dataset de origen a un dataset de destino.
    """
    return await batch_dataset_replicate(request)
