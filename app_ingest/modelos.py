from pydantic import BaseModel, Field
from typing import List, Optional, Literal, Union

class BigQuerySourceConfig(BaseModel):
    type: Literal["bigquery"] = "bigquery"
    ProjectId: str
    Dataset: str
    credentials_path: str = Field(..., description="Ruta al archivo de credenciales o ID del secreto en Secret Manager (formato: projects/{project_id}/secrets/{secret_id}/versions/{version})")
    location: str = "us-central1"

class MSSQLDestinationConfig(BaseModel):
    type: Literal["mssql"] = "mssql"
    Server: str
    Database: str
    User: str
    Password: str = Field(..., description="Contraseña o ID del secreto en Secret Manager (formato: projects/{project_id}/secrets/{secret_id}/versions/{version})")
    Port: int = 1433

class DatasetReplicationConfig(BaseModel):
    Source: BigQuerySourceConfig
    Destination: MSSQLDestinationConfig
    tables: List[str]
    schema_naming: str = "direct"
    yes: bool = True

class DatasetReplicationRequest(BaseModel):
    dataset: str = Field(..., description="Nombre del dataset a replicar")
    schema: str = Field(..., description="Esquema de destino donde se replicarán las tablas")
    schema_naming: str = "direct"# Mantenemos los campos originales para compatibilidad pero los hacemos opcionales
    yes: bool = True

class SQLSourceConfig(BaseModel):
    type: Literal["sql"] = "sql"
    uri: str = Field(..., description="URI de conexión o ID del secreto en Secret Manager (formato: projects/{project_id}/secrets/{secret_id}/versions/{version})")
    table: str

class SQLDestinationConfig(BaseModel):
    type: Literal["sql"] = "sql"
    uri: str = Field(..., description="URI de conexión o ID del secreto en Secret Manager (formato: projects/{project_id}/secrets/{secret_id}/versions/{version})")
    table: str

class ReplicationRequest(BaseModel):
    source_table: str
    destination_table: str
    schema_naming: str = "direct" 

class CSVSourceConfig(BaseModel):
    type: Literal["csv"] = "csv"
    path: str = Field(..., description="Ruta al archivo CSV")
