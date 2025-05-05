import logging
from typing import Dict, List, Tuple, Any
from google.cloud import bigquery
from sqlalchemy import create_engine, text
from .credentials import CredentialsManager

logger = logging.getLogger(__name__)

class DataValidation:
    def __init__(self, project_id: str = "datawarehouse-414323"):
        self.credentials_manager = CredentialsManager()
        self.project_id = project_id
        self.bq_client = self.credentials_manager.get_bigquery_client(self.project_id)
        
    def get_sql_server_connection(self, server: str):
        """
        Obtiene una conexión a SQL Server usando SQLAlchemy.
        
        Args:
            server: Nombre del servidor SQL Server
        """
        try:
            # Obtener la URI de conexión desde las credenciales
            mssql_secret_id = self.credentials_manager.get_secret_id(server)
            mssql_uri = self.credentials_manager.get_secret(mssql_secret_id)
            
            # Crear el engine de SQLAlchemy
            engine = create_engine(mssql_uri)
            return engine.connect()
        except Exception as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}")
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
        
    def get_sql_server_schema(self, table_name: str) -> List[Dict]:
        """
        Obtiene el esquema de una tabla en SQL Server.
        """
        try:
            with self.get_sql_server_connection() as conn:
                # Separar esquema y nombre de tabla
                schema, table = table_name.split('.')
                
                # Consulta para obtener la estructura de la tabla
                query = text("""
                    SELECT 
                        c.name AS column_name,
                        t.name AS data_type,
                        c.max_length,
                        c.precision,
                        c.scale,
                        c.is_nullable
                    FROM sys.columns c
                    INNER JOIN sys.types t ON c.user_type_id = t.user_type_id
                    INNER JOIN sys.tables tb ON c.object_id = tb.object_id
                    INNER JOIN sys.schemas s ON tb.schema_id = s.schema_id
                    WHERE s.name = :schema AND tb.name = :table
                    ORDER BY c.column_id
                """)
                
                result = conn.execute(query, {"schema": schema, "table": table})
                columns = [dict(row) for row in result]
                
                if not columns:
                    logger.warning(f"No se encontró la tabla {table} en el esquema {schema}")
                    return []
                
                return columns
                
        except Exception as e:
            logger.error(f"Error al obtener esquema de SQL Server: {str(e)}")
            raise Exception(f"Error al obtener esquema de SQL Server: {str(e)}")
        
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
        """
        Valida que la replicación se haya realizado correctamente.
        """
        try:
            # Obtener esquema de la tabla destino
            sql_schema = self.get_sql_server_schema(dest_table)
            
            if not sql_schema:
                return {
                    "success": False,
                    "error": f"No se pudo obtener el esquema de la tabla {dest_table}"
                }
            
            # Por ahora, solo verificamos que la tabla existe y tiene columnas
            return {
                "success": True,
                "message": "Validación exitosa",
                "details": {
                    "table": dest_table,
                    "columns": len(sql_schema)
                }
            }
            
        except Exception as e:
            logger.error(f"Error en la validación: {str(e)}")
            return {
                "success": False,
                "error": str(e)
            } 