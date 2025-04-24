from fastapi import FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional
import logging
import os
from dotenv import load_dotenv
from app_ingest_replicate.ingest_replicate import ReplicateService

load_dotenv()
app = FastAPI()

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class SQLSourceConfig(BaseModel):
    uri: str
    table: str

class SQLDestinationConfig(BaseModel):
    uri: str
    table: str

class ReplicationRequest(BaseModel):
    source: SQLSourceConfig
    destination: SQLDestinationConfig
    schema_naming: str = "direct"

@app.post("/replicate-table")
async def replicate_table(request: ReplicationRequest):
    """
    Endpoint para replicar una tabla de SQL a SQL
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
        
        if not result["success"]:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=result["message"]
            )
            
        return result
        
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080) 