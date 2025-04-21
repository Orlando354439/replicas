"""Hacer condición para cuando esté en medio de la replica pase por aquí para evaluar si los datos son correctos"""
import pyodbc
from typing import Any, Dict, Union
import pandas as pd
import os
from google.cloud import bigquery
from google.oauth2 import service_account
BQ_TO_SQL_TYPE_MAP = {
    'STRING': 'nvarchar(max)',
    'INTEGER': 'int',
    'INT64': 'bigint',
    'FLOAT64': 'float',
    'BOOLEAN': 'bit',
    'DATE': 'date',
    'DATETIME': 'datetime2',
    'TIMESTAMP': 'datetime2',
    'TIME': 'time',
    'BYTES': 'varbinary(max)',
    'NUMERIC': 'decimal(38,9)',
    'BIGNUMERIC': 'decimal(38,9)'
}

def SourceTable(config):
    try:
        if config.type == "bigquery":
            """
            Login = service_account.Credentials.from_service_account_file(config.credentials_path)
            os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = config.credentials_path
            client = bigquery.Client(credentials=Login)
            """
            # Usar directamente el objeto de configuración
            conexion = Queries(config)
            client = conexion.BQ_Query()
            
            # Verificar si la conexión fue exitosa
            if client is False:
                print("Error: No se pudo establecer conexión con BigQuery.")
                return False
                
            tables = client.get_table(f"{config.Dataset}.{config.Table}")
            schema = tables.schema
            columnas = [[field.name, field.field_type] for field in schema]
            df_bq = pd.DataFrame(columnas, columns=["COLUMN_NAME", "DATA_TYPE"])
            return df_bq
        else:
            return False
    except Exception as e:
        print(f"Error en SourceTable: {str(e)}")
        return False

def MainColumn(config):
    
    Validate_Orig_Table = SourceTable(config.Source)
    
    # Verificar si SourceTable devolvió False en lugar de un DataFrame
    if Validate_Orig_Table is False:
        print("Error: No se pudo obtener la estructura de la tabla de origen.")
        return False
        
    Validate_Orig_Table['SQL_TYPE'] = Validate_Orig_Table['DATA_TYPE'].map(BQ_TO_SQL_TYPE_MAP)
    try:
        # Verificar si el destino es SQL Server utilizando el atributo type de config.Destination
        if hasattr(config.Destination, 'type') and config.Destination.type == "mssql":

            conn_str = (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={config.Destination.Server};"
                f"DATABASE={config.Destination.Database};"
                f"UID={config.Destination.User};"
                f"PWD={config.Destination.Password};"
                f"TrustServerCertificate=yes;"
            )
            
            conn = pyodbc.connect(conn_str)
            cursor = conn.cursor()
     
            schema, table_name = config.Destination.Table.split('.')

            # Usamos el objeto config original, que ya tiene la estructura correcta
            #conexion = Queries(config)
            #cursor, conn = conexion.SQL_Query()
            
            # Verificar si la conexión fue exitosa
            if cursor is False or conn is False:
                print("Error: No se pudo establecer conexión con SQL Server.")
                return False
                
            # Construir la lista de columnas y sus tipos para la sentencia CREATE TABLE
            column_definitions = []
            for _, row in Validate_Orig_Table.iterrows():
                column_name = row['COLUMN_NAME']
                sql_type = row['SQL_TYPE']
                column_definitions.append(f"[{column_name}] {sql_type}")
            
            # Unir todas las definiciones de columnas en una sola cadena
            columns_sql = ", ".join(column_definitions)
            
            # Crear la sentencia SQL completa
            create_table_sql = f"CREATE TABLE {schema}.{table_name} ({columns_sql})"
            
            # Ejecutar la consulta
            cursor.execute(create_table_sql)
            conn.commit()
            
            # Cerrar la conexión
            cursor.close()
            conn.close()
            
            return Validate_Orig_Table
        else:
            print(f"Tipo de destino no soportado o no definido: {getattr(config.Destination, 'type', 'desconocido')}")
            return False
    except Exception as e:
        print(f"Error en MainColumn: {str(e)}")
        return False
