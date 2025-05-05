import logging
import json
import os
import tempfile
from google.cloud import secretmanager
from google.cloud import bigquery
from sqlalchemy import create_engine
from sqlalchemy.engine import URL
from sqlalchemy.pool import QueuePool

logger = logging.getLogger(__name__)

class CredentialsManager:
    def __init__(self):
        self.secret_client = secretmanager.SecretManagerServiceClient()
        self.SECRET_BASE = "projects/915975548656/secrets/{name}/versions/latest"
        self.temp_dir = tempfile.mkdtemp()
        self.CREDENTIALS_PATH = os.path.join(self.temp_dir, "dfor-prj-dev-ae187863db16.json")
        self._engine = None

    def get_secret_id(self, name: str) -> str:
        """
        Construye el ID del secreto basado en el nombre.
        
        Args:
            name: Nombre del secreto (proyecto de GCP o servidor SQL)
            
        Returns:    
            str: ID completo del secreto
        """
        return self.SECRET_BASE.format(name=name)

    def get_secret(self, secret_id: str) -> str:
        """Obtiene un secreto de Secret Manager."""
        try:
            response = self.secret_client.access_secret_version(request={"name": secret_id})
            return response.payload.data.decode("UTF-8")
        except Exception as e:
            logger.error(f"Error al obtener el secreto: {str(e)}")
            raise Exception(f"Error al obtener el secreto: {str(e)}")

    def save_credentials_to_file(self, credentials_json: str) -> None:
        """Guarda las credenciales en un archivo."""
        try:
            with open(self.CREDENTIALS_PATH, 'w') as f:
                f.write(credentials_json)
            logger.info(f"Credenciales guardadas en: {self.CREDENTIALS_PATH}")
        except Exception as e:
            logger.error(f"Error al guardar credenciales: {str(e)}")
            raise Exception(f"Error al guardar credenciales: {str(e)}")

    def get_bigquery_client(self, project_id: str) -> bigquery.Client:
        """
        Obtiene un cliente de BigQuery.
        
        Args:
            project_id: ID del proyecto de GCP
        """
        try:
            bigquery_secret_id = self.get_secret_id(project_id)
            bigquery_credentials = self.get_secret(bigquery_secret_id)
            self.save_credentials_to_file(bigquery_credentials)
            return bigquery.Client.from_service_account_json(self.CREDENTIALS_PATH)
        except Exception as e:
            logger.error(f"Error al obtener cliente de BigQuery: {str(e)}")
            raise Exception(f"Error al obtener cliente de BigQuery: {str(e)}")

    def get_sql_server_connection(self, server: str, database: str = None):
        """
        Obtiene una conexión a SQL Server usando SQLAlchemy.
        
        Args:
            server: Nombre del servidor SQL Server
            database: Nombre de la base de datos (opcional)
        """
        try:
            if self._engine is None:
                # Obtener las credenciales del secreto usando el servidor especificado
                mssql_secret_id = self.get_secret_id(server)
                mssql_credentials = self.get_secret(mssql_secret_id)
                
                # Parsear las credenciales del JSON
                credentials = json.loads(mssql_credentials)
                username = credentials.get('user')
                password = credentials.get('password')
                port = credentials.get('puerto', '1433')  # Puerto por defecto si no se especifica
                
                if not all([username, password]):
                    raise Exception("Las credenciales del secreto no contienen todos los campos requeridos (user, password)")
                
                # Crear URL de conexión
                connection_url = URL.create(
                    "mssql",
                    username=username,
                    password=password,
                    host=server,
                    port=port,
                    database=database,
                    query={
                        "driver": "ODBC Driver 17 for SQL Server",
                        "TrustServerCertificate": "yes",
                        "LongAsMax": "Yes",
                        "fast_executemany": "True"
                    }
                )
                
                # Crear engine con configuración de pool
                self._engine = create_engine(
                    connection_url,
                    poolclass=QueuePool,
                    pool_size=5,
                    max_overflow=10,
                    pool_timeout=30,
                    pool_recycle=1800,
                    pool_pre_ping=True
                )
                
                logger.info(f"Engine SQLAlchemy creado para: {server} usando base de datos: {database}")
            
            return self._engine.connect()
            
        except Exception as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}")
            raise Exception(f"Error al conectar a SQL Server: {str(e)}")

    def construct_bigquery_uri(self, credentials_json: str, project_id: str) -> str:
        """
        Construye la URI de conexión para BigQuery.
        
        Args:
            credentials_json: JSON de credenciales
            project_id: ID del proyecto de GCP
        """
        try:
            credentials_info = json.loads(credentials_json)
            client_email = credentials_info.get('client_email', '')
            
            logger.info(f"Usando credenciales de BigQuery:")
            logger.info(f"  - Project ID: {project_id}")
            logger.info(f"  - Client Email: {client_email}")
            
            # Guardar las credenciales en un archivo
            self.save_credentials_to_file(credentials_json)
            
            # Construir la URI de BigQuery usando el formato correcto
            uri = f"bigquery://{project_id}?credentials_path={self.CREDENTIALS_PATH}&location=us-central1"
            logger.info(f"URI construida: {uri}")
            return uri
        except Exception as e:
            logger.error(f"Error al construir URI de BigQuery: {str(e)}")
            raise Exception(f"Error al construir URI of BigQuery: {str(e)}") 