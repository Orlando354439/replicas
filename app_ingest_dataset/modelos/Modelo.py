from typing import List, Dict, Optional, Literal, Union, Any
from pydantic import BaseModel

class BigQuerySourceConfig(BaseModel):
    """Configuration for BigQuery source connection"""
    type: Literal["bigquery"] = "bigquery"
    ProjectId: str
    Dataset: str
    credentials_path: str
    location: str = "us-central1"
    
    def dict(self, *args, **kwargs) -> Dict[str, Any]:
        """Override dict method to include type"""
        result = super().dict(*args, **kwargs)
        return result

class MSSQLDestinationConfig(BaseModel):
    """Configuration for MSSQL destination connection"""
    type: Literal["mssql"] = "mssql"
    Server: str
    Database: str
    User: str
    Password: str
    Port: int = 1433

    
    def dict(self, *args, **kwargs) -> Dict[str, Any]:
        """Override dict method to include type"""
        result = super().dict(*args, **kwargs)
        return result 