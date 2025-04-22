import os
from google.cloud import bigquery
from google.oauth2 import service_account
import pyodbc


class Queries():
    def __init__(self, config):
        self.config = config

    def BQ_Query(self):
        """
        Establece una conexión con BigQuery y devuelve un cliente.
        Este cliente puede ser utilizado por otros scripts para realizar consultas.
        """
        try:
            # Determinar si config es un diccionario o un objeto
            source_config = self.config
                
            # Verificar si estamos recibiendo un diccionario (lo más común)
            if isinstance(source_config, dict):
                if 'credentials_path' not in source_config:
                    print("Error: El diccionario de configuración no tiene la clave 'credentials_path'")
                    return False
                
                credentials_path = source_config['credentials_path']
            else:
                # Si es un objeto, verificar atributos
                if not hasattr(source_config, 'credentials_path'):
                    print("Error: El objeto de configuración no tiene el atributo 'credentials_path'")
                    return False
                credentials_path = source_config.credentials_path
                
            # Usar el credentials_path para la autenticación    
            Login = service_account.Credentials.from_service_account_file(credentials_path)
            os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = credentials_path
            client = bigquery.Client(credentials=Login)
            return client
        except Exception as e:
            print(f"Error al conectar con BigQuery: {str(e)}")
            return False

    def SQL_Query(self):
        """
        Establece una conexión con SQL Server y devuelve un cursor.
        Este cursor puede ser utilizado por otros scripts para realizar consultas.
        """
        try:
            # Determinar si config es un diccionario o un objeto
            dest_config = self.config
                
            # Verificar si estamos recibiendo un diccionario (lo más común)
            if isinstance(dest_config, dict):
                # Verificar claves necesarias en el diccionario
                required_keys = ['Server', 'Database', 'User', 'Password']
                for key in required_keys:
                    if key not in dest_config:
                        print(f"Error: El diccionario de configuración no tiene la clave '{key}'")
                        return False, False
                
                Server = dest_config['Server']
                Database = dest_config['Database']
                User = dest_config['User']
                Password = dest_config['Password']
            else:
                # Verificar atributos necesarios en el objeto
                required_attrs = ['Server', 'Database', 'User', 'Password']
                for attr in required_attrs:
                    if not hasattr(dest_config, attr):
                        print(f"Error: El objeto de configuración no tiene el atributo '{attr}'")
                        return False, False
                
                Server = dest_config.Server
                Database = dest_config.Database
                User = dest_config.User
                Password = dest_config.Password
                    
            conn_str = (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={Server};"
                f"DATABASE={Database};"
                f"UID={User};"
                f"PWD={Password};"
                f"TrustServerCertificate=yes;"
            )
            conn = pyodbc.connect(conn_str)
            cursor = conn.cursor()
            return cursor, conn
        except Exception as e:
            print(f"Error al conectar con SQL Server: {str(e)}")
            return False, False
    
if __name__ == "__main__":
    print("test")
