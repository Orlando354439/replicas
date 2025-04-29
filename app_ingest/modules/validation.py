import logging
from typing import Dict, List, Tuple, Any
from google.cloud import bigquery
import pyodbc
from .credentials import CredentialsManager

logger = logging.getLogger(__name__)

class DataValidation:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.bq_client = self.credentials_manager.get_bigquery_client()
        
    def get_sql_server_connection(self) -> pyodbc.Connection:
        """Obtiene una conexión a SQL Server"""
        try:
            mssql_uri = self.credentials_manager.get_secret(self.credentials_manager.MSSQL_SECRET_ID)
            logger.info("Intentando conectar a SQL Server...")
            
            # Asegurarnos de que la URI use el driver ODBC 18
            if "driver=" in mssql_uri.lower():
                mssql_uri = mssql_uri.replace("ODBC Driver 17 for SQL Server", "ODBC Driver 18 for SQL Server")
                mssql_uri = mssql_uri.replace("ODBC Driver for SQL Server", "ODBC Driver 18 for SQL Server")
            else:
                mssql_uri += "&driver=ODBC+Driver+18+for+SQL+Server"
            
            logger.info(f"URI de conexión: {mssql_uri}")
            return pyodbc.connect(mssql_uri)
                
        except Exception as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}", exc_info=True)
            raise Exception(f"Error al conectar a SQL Server: {str(e)}")
        
    def get_bigquery_schema(self, table_name: str) -> List[Dict[str, Any]]:
        """Obtiene el esquema de una tabla en BigQuery"""
        try:
            # Asegurarnos de que el nombre de la tabla tenga el formato correcto
            if '.' in table_name:
                dataset, table = table_name.split('.')
                # Mantener el caso exacto del dataset y la tabla
                table_name = f"{dataset}.{table}"
            
            logger.info(f"Obteniendo esquema para tabla: {table_name}")
            table = self.bq_client.get_table(table_name)
            return [
                {
                    "name": field.name,
                    "type": field.field_type,
                    "mode": field.mode
                }
                for field in table.schema
            ]
        except Exception as e:
            logger.error(f"Error al obtener esquema de BigQuery: {str(e)}", exc_info=True)
            raise Exception(f"Error al obtener esquema de BigQuery: {str(e)}")
        
    def get_sql_server_schema(self, table_name: str) -> List[Dict[str, Any]]:
        """Obtiene el esquema de una tabla en SQL Server"""
        with self.get_sql_server_connection() as conn:
            cursor = conn.cursor()
            # Obtener información de columnas
            cursor.execute(f"""
                SELECT 
                    c.name as column_name,
                    t.name as data_type,
                    c.max_length,
                    c.precision,
                    c.scale,
                    c.is_nullable
                FROM sys.columns c
                INNER JOIN sys.types t ON c.user_type_id = t.user_type_id
                WHERE OBJECT_ID = OBJECT_ID(?)
            """, (table_name,))
            
            return [
                {
                    "name": row.column_name,
                    "type": row.data_type,
                    "max_length": row.max_length,
                    "precision": row.precision,
                    "scale": row.scale,
                    "is_nullable": row.is_nullable
                }
                for row in cursor.fetchall()
            ]
            
    def get_bigquery_row_count(self, table_name: str) -> int:
        """Obtiene el número de registros en una tabla de BigQuery"""
        query = f"SELECT COUNT(*) as count FROM `{table_name}`"
        query_job = self.bq_client.query(query)
        results = query_job.result()
        return next(results).count
        
    def get_sql_server_row_count(self, table_name: str) -> int:
        """Obtiene el número de registros en una tabla de SQL Server"""
        with self.get_sql_server_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            return cursor.fetchone()[0]
            
    def get_sql_type_for_bigquery_type(self, bq_type: str) -> str:
        """Obtiene el tipo de dato SQL Server correspondiente a un tipo de BigQuery"""
        type_mapping = {
            "STRING": "nvarchar(max)",
            "INTEGER": "int",
            "FLOAT": "float",
            "BOOLEAN": "bit",
            "TIMESTAMP": "datetime2",
            "DATE": "date",
            "DATETIME": "datetime2",
            "NUMERIC": "decimal(38,9)",
            "BYTES": "varbinary(max)",
            "TIME": "time",
            "RECORD": "nvarchar(max)",  # Para tipos complejos, los convertimos a JSON
            "ARRAY": "nvarchar(max)"    # Para arrays, los convertimos a JSON
        }
        return type_mapping.get(bq_type, "nvarchar(max)")
        
    def add_missing_columns(self, table_name: str, missing_columns: List[Dict[str, Any]]) -> bool:
        """
        Agrega las columnas faltantes a la tabla de SQL Server
        
        Args:
            table_name: Nombre de la tabla en SQL Server
            missing_columns: Lista de columnas faltantes con su información
            
        Returns:
            bool: True si se agregaron todas las columnas exitosamente
        """
        try:
            with self.get_sql_server_connection() as conn:
                cursor = conn.cursor()
                
                for column in missing_columns:
                    sql_type = self.get_sql_type_for_bigquery_type(column["type"])
                    column_name = column["name"]
                    
                    # Construir el comando ALTER TABLE
                    alter_command = f"""
                    ALTER TABLE {table_name}
                    ADD [{column_name}] {sql_type} NULL
                    """
                    
                    logger.info(f"Agregando columna {column_name} con tipo {sql_type}")
                    cursor.execute(alter_command)
                    
                conn.commit()
                return True
                
        except Exception as e:
            logger.error(f"Error al agregar columnas faltantes: {str(e)}", exc_info=True)
            return False
            
    def compare_schemas(self, bq_schema: List[Dict], sql_schema: List[Dict]) -> Tuple[bool, List[str], List[Dict]]:
        """
        Compara los esquemas de BigQuery y SQL Server
        
        Returns:
            Tuple[bool, List[str], List[Dict]]: 
                - bool: Si los esquemas coinciden
                - List[str]: Lista de diferencias encontradas
                - List[Dict]: Lista de columnas faltantes
        """
        differences = []
        missing_columns = []
        
        # Verificar número de columnas
        if len(bq_schema) != len(sql_schema):
            differences.append(f"Número diferente de columnas: BigQuery={len(bq_schema)}, SQL Server={len(sql_schema)}")
            
        # Comparar cada columna
        for bq_col in bq_schema:
            sql_col = next((col for col in sql_schema if col["name"].lower() == bq_col["name"].lower()), None)
            
            if not sql_col:
                differences.append(f"Columna {bq_col['name']} no existe en SQL Server")
                missing_columns.append(bq_col)
                continue
                
            # Verificar tipo de dato
            expected_type = self.get_sql_type_for_bigquery_type(bq_col["type"])
            if not expected_type or expected_type.lower() != sql_col["type"].lower():
                differences.append(
                    f"Tipo de dato diferente para {bq_col['name']}: "
                    f"BigQuery={bq_col['type']}, SQL Server={sql_col['type']}"
                )
                
        return len(differences) == 0, differences, missing_columns
        
    def validate_replication(self, source_table: str, dest_table: str) -> Dict[str, Any]:
        """Realiza todas las validaciones necesarias"""
        try:
            # Obtener esquemas
            bq_schema = self.get_bigquery_schema(source_table)
            sql_schema = self.get_sql_server_schema(dest_table)
            
            # Obtener conteos
            bq_count = self.get_bigquery_row_count(source_table)
            sql_count = self.get_sql_server_row_count(dest_table)
            
            # Comparar esquemas
            schemas_match, schema_differences, missing_columns = self.compare_schemas(bq_schema, sql_schema)
            
            # Si hay columnas faltantes, intentar agregarlas
            if missing_columns:
                logger.info(f"Intentando agregar {len(missing_columns)} columnas faltantes")
                columns_added = self.add_missing_columns(dest_table, missing_columns)
                if columns_added:
                    logger.info("Columnas faltantes agregadas exitosamente")
                    # Actualizar el esquema de SQL Server después de agregar las columnas
                    sql_schema = self.get_sql_server_schema(dest_table)
                    # Volver a comparar los esquemas
                    schemas_match, schema_differences, _ = self.compare_schemas(bq_schema, sql_schema)
                else:
                    logger.error("No se pudieron agregar las columnas faltantes")
            
            # Preparar resultado
            result = {
                "success": schemas_match and bq_count == sql_count,
                "row_counts": {
                    "bigquery": bq_count,
                    "sql_server": sql_count,
                    "match": bq_count == sql_count
                },
                "schema_validation": {
                    "match": schemas_match,
                    "differences": schema_differences,
                    "missing_columns_added": len(missing_columns) if missing_columns else 0
                }
            }
            
            logger.info(f"Validación completada: {result}")
            return result
            
        except Exception as e:
            logger.error(f"Error en la validación: {str(e)}", exc_info=True)
            return {
                "success": False,
                "error": str(e)
            } 