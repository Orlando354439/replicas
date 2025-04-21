from pydantic import BaseModel
from typing import Optional, Dict, Any

class BigQuerySourceConfig(BaseModel):
    """Configuration for BigQuery source connection"""
    type: str = "bigquery"
    ProjectId: str
    Dataset: str
    Table: Optional[str] = None
    credentials_path: str
    location: str = "us-central1"
    
    def dict(self, *args, **kwargs) -> Dict[str, Any]:
        """Override dict method to include type"""
        result = super().dict(*args, **kwargs)
        return result

class MSSQLDestinationConfig(BaseModel):
    """Configuration for MSSQL destination connection"""
    type: str = "mssql"
    Server: str
    Database: str
    User: str
    Password: str
    Port: int = 1433

    
    def dict(self, *args, **kwargs) -> Dict[str, Any]:
        """Override dict method to include type"""
        result = super().dict(*args, **kwargs)
        return result 