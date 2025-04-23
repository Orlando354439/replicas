from pydantic import BaseModel
from typing import List, Optional

class BigQuerySourceConfig(BaseModel):
    type: str = "bigquery"
    ProjectId: str
    Dataset: str
    credentials_path: str
    location: str

class MSSQLDestinationConfig(BaseModel):
    type: str = "mssql"
    uri: str
    table: str

class DatasetReplicationConfig(BaseModel):
    Source: BigQuerySourceConfig
    Destination: MSSQLDestinationConfig
    schema_naming: str = "direct"
    yes: bool = True

class DatasetReplicationRequest(BaseModel):
    dataset_replications: List[DatasetReplicationConfig]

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