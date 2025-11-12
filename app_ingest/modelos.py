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
    schedule: Optional[str] = Field(
        "0 * * * *",
        description="Estrategia de automatización",
        example="Default: 0 * * * * (Cada hora))"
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
                "schedule": "Estrategia de automatización"
            }
        }
