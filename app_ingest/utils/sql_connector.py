import os
import pyodbc
import pandas as pd
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

class SQLServerConnector:
    """Clase para gestionar conexiones a SQL Server usando ODBC Driver 17"""
    
    def __init__(self, server=None, database=None, username=None, password=None):
        """
        Inicializa el conector SQL Server.
        Si no se proporcionan parámetros, intenta obtenerlos de variables de entorno.
        """
        self.server = server or os.getenv("SQL_SERVER")
        self.database = database or os.getenv("SQL_DATABASE")
        self.username = username or os.getenv("SQL_USERNAME")
        self.password = password or os.getenv("SQL_PASSWORD")
        
        if not self.server or not self.database:
            raise ValueError("Se requieren los parámetros server y database.")
    
    def get_connection_string(self):
        """Retorna la cadena de conexión apropiada basada en la información proporcionada"""
        if self.username and self.password:
            # Autenticación con usuario y contraseña
            return (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={self.server};"
                f"DATABASE={self.database};"
                f"UID={self.username};"
                f"PWD={self.password};"
            )
        else:
            # Autenticación de Windows integrada
            return (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={self.server};"
                f"DATABASE={self.database};"
                f"Trusted_Connection=yes;"
            )
    
    def connect(self):
        """Establece y retorna una conexión a SQL Server"""
        conn_str = self.get_connection_string()
        return pyodbc.connect(conn_str)
    
    def execute_query(self, query, params=None):
        """Ejecuta una consulta SQL y retorna los resultados como una lista de diccionarios"""
        with self.connect() as conn:
            cursor = conn.cursor()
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
    
    def execute_query_to_df(self, query, params=None):
        """Ejecuta una consulta SQL y retorna los resultados como un DataFrame de pandas"""
        with self.connect() as conn:
            if params:
                return pd.read_sql(query, conn, params=params)
            else:
                return pd.read_sql(query, conn)
    
    def execute_non_query(self, query, params=None):
        """Ejecuta una consulta que no retorna resultados (INSERT, UPDATE, DELETE)"""
        with self.connect() as conn:
            cursor = conn.cursor()
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            conn.commit()
            return cursor.rowcount 