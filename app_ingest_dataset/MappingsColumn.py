"""Hacer condición para cuando esté en medio de la replica pase por aquí para evaluar si los datos son correctos"""
import pyodbc
from typing import Any, Dict, Union
import pandas as pd
import os
from google.cloud import bigquery
from google.oauth2 import service_account
from app_ingest_dataset.ServerQueries import Queries
import logging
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
def get_destination_table(destination_config: Dict) -> str:
    """
    Devuelve el nombre de la tabla de destino basado en el tipo de base de datos
    
    Args:
        destination_config: Configuración de destino
        
    Returns:
        str: Nombre de la tabla formateado
    """
    try:
        # Verificar si tenemos la clave Table
        if "Table" not in destination_config:
            print("Error: No se encontró la clave 'Table' en la configuración")
            return ""
            
        table_name = destination_config["Table"]
        print(f"Procesando nombre de tabla para destino: {table_name}")
        
        # Si ya tiene formato esquema.tabla, devolverlo directamente
        if "." in table_name:
            print(f"La tabla ya tiene formato esquema.tabla: {table_name}")
            return table_name
        
        # Verificar si table_name tiene un guion bajo para extraer el esquema
        if "_" in table_name:
            # Obtener la primera parte como esquema y el resto como nombre de tabla
            extract_schema = table_name.split("_", 1)
            
            if len(extract_schema) == 2:
                eliminate_schema = extract_schema[0]
                join_schema = extract_schema[1]
                
                formatted_table = f"{eliminate_schema}.{join_schema}"
                print(f"Tabla formateada con esquema desde guion bajo: {formatted_table}")
                return formatted_table
            
        # Si no tiene guion bajo o no se pudo dividir correctamente, usar dbo como esquema
        formatted_table = f"dbo.{table_name}"
        print(f"Usando esquema predeterminado: {formatted_table}")
        return formatted_table
            
    except Exception as e:
        logging.error(f"Error al obtener la tabla de destino: {str(e)}")
        print(f"ERROR en get_destination_table: {str(e)}")
        return f"dbo.{destination_config.get('Table', 'default_table')}"
def SourceTable(config):
    try:
        if config['type'] == "bigquery":
            # Usar directamente el objeto de configuración
            conexion = Queries(config)
            client = conexion.BQ_Query()
            
            # Verificar si la conexión fue exitosa
            if client is False:
                print("Error: No se pudo establecer conexión con BigQuery.")
                return False
            
            # Construir el nombre completo de la tabla para BigQuery
            
            tables = client.get_table(f"{config['Table']}")
            schema = tables.schema
            columnas = [[field.name, field.field_type]  for field in schema if not field.name.startswith('_')]
            df_bq = pd.DataFrame(columnas, columns=["COLUMN_NAME", "DATA_TYPE"])
            return df_bq
        else:
            return False
    except Exception as e:
        print(f"Error en SourceTable: {str(e)}")
        return False

def MainColumn(config):
    
    Validate_Orig_Table = SourceTable(config["Source"])
    
    
    # Verificar si SourceTable devolvió False en lugar de un DataFrame
    if Validate_Orig_Table is False:
        print("Error: No se pudo obtener la estructura de la tabla de origen.")
        return False
        
    Validate_Orig_Table['SQL_TYPE'] = Validate_Orig_Table['DATA_TYPE'].map(BQ_TO_SQL_TYPE_MAP)
    try:

        # Verificar si el destino es SQL Server utilizando el atributo type de config.Destination
        if "type" in config["Destination"] and config["Destination"]["type"] == "mssql":
            
            original_table = get_destination_table(config["Source"])
            schema, table_name = original_table.split('.')

            # Usamos el objeto config original, que ya tiene la estructura correcta
            conexion = Queries(config["Destination"])
            cursor, conn = conexion.SQL_Query()
            
            # Verificar si la conexión fue exitosa
            if cursor is False or conn is False:
                print("Error: No se pudo establecer conexión con SQL Server.")
                return False
            
            # Verificar si el esquema existe y crearlo si no existe
            try:
                # Consultar si el esquema existe
                check_schema_query = f"""
                SELECT COUNT(1) FROM sys.schemas WHERE name = '{schema}'
                """
                cursor.execute(check_schema_query)
                schema_exists = cursor.fetchone()[0] > 0
                
                # Si el esquema no existe, crearlo
                if not schema_exists:
                    print(f"El esquema {schema} no existe. Creándolo...")
                    create_schema_query = f"CREATE SCHEMA [{schema}]"
                    cursor.execute(create_schema_query)
                    conn.commit()
                    print(f"Esquema {schema} creado exitosamente.")
            except Exception as e:
                print(f"Error al verificar/crear el esquema: {str(e)}")
                # Si hay un error al crear el esquema, usar dbo
                schema = "dbo"
                print(f"Usando esquema predeterminado 'dbo' en su lugar.")
                  
            # Construir la lista de columnas y sus tipos para la sentencia CREATE TABLE
            column_definitions = []
            for _, row in Validate_Orig_Table.iterrows():
                column_name = row['COLUMN_NAME']
                sql_type = row['SQL_TYPE']
                column_definitions.append(f"[{column_name}] {sql_type}")
            # Unir todas las definiciones de columnas en una sola cadena
            columns_sql = ", ".join(column_definitions)
            # Crear la sentencia SQL completa
            create_table_sql = f"CREATE TABLE [{schema}].[{table_name}] ({columns_sql})"
            
            # Ejecutar la consulta
            try:
                cursor.execute(create_table_sql)
                conn.commit()
                print(f"Tabla {schema}.{table_name} creada exitosamente")
            except Exception as e:
                print(f"Error al crear tabla: {str(e)}")
                # Cerrar la conexión
                cursor.close()
                conn.close()
                return False
            
            # Cerrar la conexión
            cursor.close()
            conn.close()
            table = f"{schema}.{table_name}" 
            
            # Actualizar la tabla destino en la configuración para el comando ingestr
            if "Destination" in config:
                if "Table" not in config["Destination"]:
                    config["Destination"]["Table"] = table
            return table
        else:
            print(f"Tipo de destino no soportado o no definido: {config['Destination'].get('type', 'desconocido')}")
            return False
    except Exception as e:
        print(f"Error en MainColumn: {str(e)}")
        return False


