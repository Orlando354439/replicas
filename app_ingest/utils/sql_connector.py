import os
import pyodbc
import pandas as pd
from dotenv import load_dotenv
from urllib.parse import urlparse, parse_qs
import logging
from google.cloud import secretmanager

# Configurar logging
logger = logging.getLogger(__name__)

class SQLServerConnector:
    """Clase para gestionar conexiones a SQL Server usando ODBC Driver 17"""
    
    def __init__(self, connection_string=None, use_secret=True):
        """
        Inicializa el conector SQL Server.
        Args:
            connection_string: URL de conexión completa (opcional)
            use_secret: Si debe usar Secret Manager para obtener credenciales
        """
        self.secret_client = None
        if use_secret:
            self.secret_client = secretmanager.SecretManagerServiceClient()
            self.MSSQL_SECRET_ID = "projects/915975548656/secrets/DEAOFINET15/versions/latest"
            connection_string = self._get_secret_connection_string()
        
        if connection_string:
            # Parsear la URL de conexión
            parsed = urlparse(connection_string.replace('mssql://', 'http://'))  # Hack para que urlparse funcione con mssql://
            query_params = parse_qs(parsed.query)
            
            # Extraer componentes de la URL
            self.username = parsed.username
            self.password = parsed.password
            self.server = parsed.hostname
            self.port = parsed.port or 1433  # Puerto por defecto
            self.database = parsed.path.lstrip('/')
            
            # Extraer parámetros adicionales
            self.trust_server_certificate = query_params.get('TrustServerCertificate', ['yes'])[0]
            self.driver = query_params.get('driver', ['ODBC Driver 17 for SQL Server'])[0]
        else:
            # Usar variables de entorno como respaldo
            load_dotenv()
            self.server = os.getenv("SQL_SERVER")
            self.port = int(os.getenv("SQL_PORT", "1433"))
            self.database = os.getenv("SQL_DATABASE")
            self.username = os.getenv("SQL_USERNAME")
            self.password = os.getenv("SQL_PASSWORD")
            self.trust_server_certificate = "yes"
            self.driver = "ODBC Driver 17 for SQL Server"
        
        if not self.server or not self.database:
            raise ValueError("Se requieren los parámetros server y database.")

    def _get_secret_connection_string(self) -> str:
        """Obtiene la cadena de conexión desde Secret Manager."""
        try:
            response = self.secret_client.access_secret_version(request={"name": self.MSSQL_SECRET_ID})
            return response.payload.data.decode("UTF-8")
        except Exception as e:
            logger.error(f"Error al obtener el secreto de conexión: {str(e)}")
            raise Exception(f"Error al obtener el secreto de conexión: {str(e)}")
    
    def get_connection_string(self):
        """Retorna la cadena de conexión apropiada basada en la información proporcionada"""
        if self.username and self.password:
            # Autenticación con usuario y contraseña
            return (
                f"DRIVER={{{self.driver}}};"
                f"SERVER={self.server},{self.port};"
                f"DATABASE={self.database};"
                f"UID={self.username};"
                f"PWD={self.password};"
                f"Connection Timeout=30;"
                f"TrustServerCertificate={self.trust_server_certificate};"
                f"Encrypt=yes;"
            )
        else:
            # Autenticación de Windows integrada
            return (
                f"DRIVER={{{self.driver}}};"
                f"SERVER={self.server},{self.port};"
                f"DATABASE={self.database};"
                f"Trusted_Connection=yes;"
                f"Connection Timeout=30;"
                f"TrustServerCertificate={self.trust_server_certificate};"
                f"Encrypt=yes;"
            )
    
    def connect(self):
        """Establece y retorna una conexión a SQL Server"""
        try:
            conn_str = self.get_connection_string()
            logger.info(f"Intentando conectar a SQL Server: {self.server}:{self.port}")
            return pyodbc.connect(conn_str, timeout=30)
        except pyodbc.Error as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}")
            raise Exception(f"Error al conectar a SQL Server: {str(e)}")
    
    def execute_query(self, query, params=None):
        """Ejecuta una consulta SQL y retorna los resultados como una lista de diccionarios"""
        with self.connect() as conn:
            cursor = conn.cursor()
            try:
                if params:
                    cursor.execute(query, params)
                else:
                    cursor.execute(query)
                    
                if cursor.description:
                    columns = [column[0] for column in cursor.description]
                    results = []
                    for row in cursor.fetchall():
                        results.append(dict(zip(columns, row)))
                    return results
                
                return None
            except Exception as e:
                logger.error(f"Error al ejecutar consulta: {str(e)}")
                raise Exception(f"Error al ejecutar consulta: {str(e)}")
    
    def execute_query_to_df(self, query, params=None):
        """Ejecuta una consulta SQL y retorna los resultados como un DataFrame de pandas"""
        with self.connect() as conn:
            try:
                if params:
                    return pd.read_sql(query, conn, params=params)
                else:
                    return pd.read_sql(query, conn)
            except Exception as e:
                logger.error(f"Error al ejecutar consulta a DataFrame: {str(e)}")
                raise Exception(f"Error al ejecutar consulta a DataFrame: {str(e)}")
    
    def execute_non_query(self, query, params=None):
        """Ejecuta una consulta que no retorna resultados (INSERT, UPDATE, DELETE)"""
        with self.connect() as conn:
            cursor = conn.cursor()
            try:
                if params:
                    cursor.execute(query, params)
                else:
                    cursor.execute(query)
                conn.commit()
                return cursor.rowcount
            except Exception as e:
                logger.error(f"Error al ejecutar non-query: {str(e)}")
                raise Exception(f"Error al ejecutar non-query: {str(e)}") 