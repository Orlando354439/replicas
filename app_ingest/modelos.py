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
    source_project: str = Field(
        ...,
        description="Proyecto de BigQuery origen",
        example="Proyecto de BigQuery"
    )
    source_dataset: str = Field(
        ...,
        description="Dataset de BigQuery origen",
        example="Dataset de BigQuery"
    )
    source_table: str = Field(
        ...,
        description="Nombre de la tabla origen",
        example="Nombre de la tabla"
    )
    dest_server: str = Field(
        ...,
        description="Nombre del servidor SQL Server destino",
        example="Servidor SQL Server destino"
    )
    dest_database: str = Field(
        ...,
        description="Nombre de la base de datos SQL Server destino",
        example="Base de datos SQL Server destino"
    )
    dest_table: str = Field(
        ...,
        description="Nombre de la tabla destino (incluyendo esquema, ej: dbo.Tabla)",
        example="Tabla destino (incluyendo esquema, ex: dbo.Tabla)"
    )
    reference_table: Optional[str] = Field(
        None,
        description="Tabla de referencia en SQL Server para obtener la estructura (opcional, formato: esquema.tabla)",
        example="MSWSch.tabla_referencia"
    )
    schema_naming: str = Field(
        default="direct",
        description="Estrategia de nombrado (opcional, por defecto 'direct') ESTA DEJEMOSA SIEMPRE POR DEFAULT",
        example="Estrategia de nombrado (opcional, por defecto 'direct') ESTA DEJEMOSA SIEMPRE POR DEFAULT"
    )

    class Config:
        schema_extra = {
            "example": {
                "source_project": "Proyecto de BigQuery",
                "source_dataset": "Dataset de BigQuery",
                "source_table": "Nombre de la tabla",
                "dest_server": "Servidor SQL Server destino",
                "dest_database": "Base de datos SQL Server destino",
                "dest_table": "Tabla destino (incluyendo esquema, ex: dbo.Tabla)",
                "reference_table": "MSWSch.tabla_referencia",
                "schema_naming": "Estrategia de nombrado (opcional, por defecto 'direct') ESTA DEJEMOSA SIEMPRE POR DEFAULT"
            }
        }

class CSVSourceConfig(BaseModel):
    type: Literal["csv"] = "csv"
    path: str = Field(..., description="Ruta al archivo CSV")
