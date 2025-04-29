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
        self.BIGQUERY_SECRET_ID = "projects/915975548656/secrets/datawarehouse/versions/latest"
        self.MSSQL_SECRET_ID = "projects/915975548656/secrets/DEAOFINET15/versions/latest"
        self.temp_dir = tempfile.mkdtemp()
        self.CREDENTIALS_PATH = os.path.join(self.temp_dir, "dfor-prj-dev-ae187863db16.json")
        self._engine = None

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

    def get_bigquery_client(self) -> bigquery.Client:
        """Obtiene un cliente de BigQuery."""
        try:
            bigquery_credentials = self.get_secret(self.BIGQUERY_SECRET_ID)
            self.save_credentials_to_file(bigquery_credentials)
            return bigquery.Client.from_service_account_json(self.CREDENTIALS_PATH)
        except Exception as e:
            logger.error(f"Error al obtener cliente de BigQuery: {str(e)}")
            raise Exception(f"Error al obtener cliente de BigQuery: {str(e)}")

    def get_sql_server_connection(self):
        """Obtiene una conexión a SQL Server usando SQLAlchemy."""
        try:
            if self._engine is None:
                # Obtener la cadena de conexión del secreto
                mssql_connection_string = self.get_secret(self.MSSQL_SECRET_ID)
                
                # Verificar que la cadena de conexión comienza con mssql://
                if not mssql_connection_string.startswith('mssql://'):
                    raise Exception("La cadena de conexión no tiene el formato correcto (debe comenzar con mssql://)")
                
                # Extraer los componentes de la cadena de conexión
                connection_parts = mssql_connection_string.replace('mssql://', '').split('@')
                if len(connection_parts) != 2:
                    raise Exception("Formato de cadena de conexión inválido")
                
                # Extraer credenciales
                credentials = connection_parts[0].split(':')
                if len(credentials) != 2:
                    raise Exception("Formato de credenciales inválido")
                username, password = credentials
                
                # Extraer servidor y base de datos
                server_db = connection_parts[1].split('/')
                if len(server_db) != 2:
                    raise Exception("Formato de servidor/base de datos inválido")
                
                server = server_db[0]
                db_params = server_db[1].split('?')
                database = db_params[0]
                
                # Crear URL de conexión
                connection_url = URL.create(
                    "mssql+pyodbc",
                    username=username,
                    password=password,
                    host=server,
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
                
                logger.info(f"Engine SQLAlchemy creado para: {server}")
            
            return self._engine.connect()
            
        except Exception as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}")
            raise Exception(f"Error al conectar a SQL Server: {str(e)}")

    def construct_bigquery_uri(self, credentials_json: str) -> str:
        """Construye la URI de conexión para BigQuery."""
        try:
            credentials_info = json.loads(credentials_json)
            project_id = credentials_info.get('project_id', 'datawarehouse-414323')
            client_email = credentials_info.get('client_email', '')
            
            logger.info(f"Usando credenciales de BigQuery:")
            logger.info(f"  - Project ID: {project_id}")
            logger.info(f"  - Client Email: {client_email}")
            
            # Verificar que estamos usando la SA correcta
            if client_email != "data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com":
                logger.warning(f"SA incorrecta: {client_email}. Se esperaba: data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com")
            
            # Guardar las credenciales en un archivo
            self.save_credentials_to_file(credentials_json)
            
            # Construir la URI de BigQuery usando el formato correcto
            uri = f"bigquery://{project_id}?credentials_path={self.CREDENTIALS_PATH}&location=us-central1"
            logger.info(f"URI construida: {uri}")
            return uri
        except Exception as e:
            logger.error(f"Error al construir URI de BigQuery: {str(e)}")
            raise Exception(f"Error al construir URI of BigQuery: {str(e)}") 