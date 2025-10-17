from pydantic import BaseModel, Field
from typing import Optional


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
