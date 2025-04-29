import logging
import pyodbc
from typing import Dict, List, Optional, Tuple
from google.cloud import bigquery
import json
import os
import tempfile
from google.cloud import secretmanager

logger = logging.getLogger(__name__)

class TableStructureManager:
    def __init__(self):
        self.secret_client = secretmanager.SecretManagerServiceClient()
        self.BIGQUERY_SECRET_ID = "projects/915975548656/secrets/datawarehouse/versions/latest"
        self.MSSQL_SECRET_ID = "projects/915975548656/secrets/DEAOFINET15/versions/latest"
        self.temp_dir = tempfile.mkdtemp()
        self.CREDENTIALS_PATH = os.path.join(self.temp_dir, "dfor-prj-dev-ae187863db16.json")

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

    def get_sql_server_connection(self) -> pyodbc.Connection:
        """Obtiene una conexión a SQL Server."""
        try:
            mssql_credentials = json.loads(self.get_secret(self.MSSQL_SECRET_ID))
            conn_str = (
                f"DRIVER={{SQL Server}};"
                f"SERVER={mssql_credentials['server']};"
                f"DATABASE=datalake;"
                f"UID={mssql_credentials['username']};"
                f"PWD={mssql_credentials['password']}"
            )
            return pyodbc.connect(conn_str)
        except Exception as e:
            logger.error(f"Error al conectar a SQL Server: {str(e)}")
            raise Exception(f"Error al conectar a SQL Server: {str(e)}")

    def check_bigquery_table_empty(self, table_id: str) -> bool:
        """Verifica si una tabla de BigQuery está vacía."""
        try:
            client = self.get_bigquery_client()
            query = f"SELECT COUNT(*) as count FROM `{table_id}`"
            query_job = client.query(query)
            results = query_job.result()
            row = next(iter(results))
            return row.count == 0
        except Exception as e:
            logger.error(f"Error al verificar tabla en BigQuery: {str(e)}")
            raise Exception(f"Error al verificar tabla en BigQuery: {str(e)}")

    def get_table_structure_from_sql_server(self, table_name: str) -> List[Dict]:
        """Obtiene la estructura de una tabla desde SQL Server."""
        try:
            conn = self.get_sql_server_connection()
            cursor = conn.cursor()
            
            query = """
            SELECT 
                c.name AS column_name,
                t.name AS data_type,
                c.max_length,
                c.precision,
                c.scale,
                c.is_nullable
            FROM sys.columns c
            INNER JOIN sys.types t ON c.user_type_id = t.user_type_id
            WHERE OBJECT_ID = OBJECT_ID(?)
            ORDER BY c.column_id
            """
            
            cursor.execute(query, (table_name,))
            columns = []
            
            for row in cursor.fetchall():
                column = {
                    'name': row.column_name,
                    'type': row.data_type,
                    'max_length': row.max_length,
                    'precision': row.precision,
                    'scale': row.scale,
                    'is_nullable': row.is_nullable
                }
                columns.append(column)
            
            return columns
        except Exception as e:
            logger.error(f"Error al obtener estructura de tabla desde SQL Server: {str(e)}")
            raise Exception(f"Error al obtener estructura de tabla desde SQL Server: {str(e)}")
        finally:
            if 'cursor' in locals():
                cursor.close()
            if 'conn' in locals():
                conn.close()

    def create_table_in_sql_server(self, table_name: str, columns: List[Dict]) -> None:
        """Crea una tabla en SQL Server con la estructura especificada."""
        try:
            conn = self.get_sql_server_connection()
            cursor = conn.cursor()
            
            # Construir la definición de columnas
            column_definitions = []
            for col in columns:
                col_def = f"[{col['name']}] {col['type']}"
                
                # Agregar longitud/precisión/scale según el tipo de dato
                if col['type'] in ('varchar', 'nvarchar', 'char', 'nchar'):
                    col_def += f"({col['max_length']})"
                elif col['type'] in ('decimal', 'numeric'):
                    col_def += f"({col['precision']}, {col['scale']})"
                
                # Agregar NULL/NOT NULL
                col_def += " NULL" if col['is_nullable'] else " NOT NULL"
                
                column_definitions.append(col_def)
            
            # Construir y ejecutar el CREATE TABLE
            create_table_sql = f"""
            IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = '{table_name}')
            CREATE TABLE {table_name} (
                {', '.join(column_definitions)}
            )
            """
            
            cursor.execute(create_table_sql)
            conn.commit()
            logger.info(f"Tabla {table_name} creada exitosamente en SQL Server")
            
        except Exception as e:
            logger.error(f"Error al crear tabla en SQL Server: {str(e)}")
            raise Exception(f"Error al crear tabla en SQL Server: {str(e)}")
        finally:
            if 'cursor' in locals():
                cursor.close()
            if 'conn' in locals():
                conn.close()

    async def validate_and_create_structure(
        self,
        bigquery_table: str,
        sql_server_table: str
    ) -> Dict[str, Any]:
        """
        Valida si la tabla de BigQuery está vacía y crea la estructura en SQL Server si es necesario.
        
        Args:
            bigquery_table: Nombre completo de la tabla en BigQuery
            sql_server_table: Nombre de la tabla en SQL Server
            
        Returns:
            Dict con el resultado de la operación
        """
        try:
            # Verificar si la tabla de BigQuery está vacía
            is_empty = self.check_bigquery_table_empty(bigquery_table)
            
            if is_empty:
                logger.info(f"La tabla {bigquery_table} está vacía. Obteniendo estructura desde SQL Server...")
                
                # Obtener estructura desde SQL Server
                columns = self.get_table_structure_from_sql_server(sql_server_table)
                
                # Crear tabla en SQL Server
                self.create_table_in_sql_server(sql_server_table, columns)
                
                return {
                    "success": True,
                    "message": f"✅ Tabla {sql_server_table} creada exitosamente con estructura de referencia",
                    "details": {
                        "columns": columns,
                        "source_table": sql_server_table
                    }
                }
            else:
                return {
                    "success": True,
                    "message": f"ℹ️ La tabla {bigquery_table} contiene datos, no es necesario crear estructura",
                    "details": None
                }
                
        except Exception as e:
            logger.error(f"Error en validación y creación de estructura: {str(e)}", exc_info=True)
            return {
                "success": False,
                "message": f"❌ Error: {str(e)}",
                "details": None
            }

    def get_table_structure_from_bigquery(self, table_id: str) -> List[Dict]:
        """Obtiene la estructura de una tabla desde BigQuery."""
        try:
            client = self.get_bigquery_client()
            table = client.get_table(table_id)
            columns = []
            
            for field in table.schema:
                column = {
                    'name': field.name,
                    'type': field.field_type,
                    'mode': field.mode,
                    'description': field.description
                }
                columns.append(column)
            
            return columns
        except Exception as e:
            logger.error(f"Error al obtener estructura de tabla desde BigQuery: {str(e)}")
            raise Exception(f"Error al obtener estructura de tabla desde BigQuery: {str(e)}")

    def compare_table_structures(
        self,
        source_columns: List[Dict],
        target_columns: List[Dict]
    ) -> Dict[str, Any]:
        """
        Compara las estructuras de dos tablas y determina los cambios necesarios.
        
        Args:
            source_columns: Estructura de la tabla origen
            target_columns: Estructura de la tabla destino
            
        Returns:
            Dict con los cambios necesarios
        """
        try:
            # Crear diccionarios para acceso rápido
            source_dict = {col['name']: col for col in source_columns}
            target_dict = {col['name']: col for col in target_columns}
            
            # Encontrar columnas faltantes
            missing_columns = [col for col in source_columns if col['name'] not in target_dict]
            
            # Encontrar columnas con tipos diferentes
            type_mismatches = []
            for col in source_columns:
                if col['name'] in target_dict:
                    source_type = col['type']
                    target_type = target_dict[col['name']]['type']
                    if source_type != target_type:
                        type_mismatches.append({
                            'column': col['name'],
                            'source_type': source_type,
                            'target_type': target_type
                        })
            
            # Verificar orden de columnas
            order_mismatch = False
            for i, (source_col, target_col) in enumerate(zip(source_columns, target_columns)):
                if source_col['name'] != target_col['name']:
                    order_mismatch = True
                    break
            
            return {
                'missing_columns': missing_columns,
                'type_mismatches': type_mismatches,
                'order_mismatch': order_mismatch,
                'needs_adjustment': bool(missing_columns or type_mismatches or order_mismatch)
            }
        except Exception as e:
            logger.error(f"Error al comparar estructuras de tablas: {str(e)}")
            raise Exception(f"Error al comparar estructuras de tablas: {str(e)}")

    def generate_adjustment_sql(
        self,
        table_name: str,
        comparison_result: Dict[str, Any]
    ) -> str:
        """
        Genera el SQL necesario para ajustar la estructura de la tabla.
        
        Args:
            table_name: Nombre de la tabla a ajustar
            comparison_result: Resultado de la comparación de estructuras
            
        Returns:
            str: SQL para ajustar la estructura
        """
        try:
            sql_statements = []
            
            # Agregar columnas faltantes
            for col in comparison_result['missing_columns']:
                sql_statements.append(f"ALTER TABLE {table_name} ADD [{col['name']}] {col['type']}")
            
            # Ajustar tipos de datos
            for mismatch in comparison_result['type_mismatches']:
                sql_statements.append(
                    f"ALTER TABLE {table_name} ALTER COLUMN [{mismatch['column']}] {mismatch['target_type']}"
                )
            
            # Si hay desorden en las columnas, necesitamos recrear la tabla
            if comparison_result['order_mismatch']:
                # Crear tabla temporal con el orden correcto
                temp_table = f"{table_name}_temp"
                sql_statements.append(f"SELECT * INTO {temp_table} FROM {table_name}")
                sql_statements.append(f"DROP TABLE {table_name}")
                sql_statements.append(f"EXEC sp_rename '{temp_table}', '{table_name}'")
            
            return ";\n".join(sql_statements)
        except Exception as e:
            logger.error(f"Error al generar SQL de ajuste: {str(e)}")
            raise Exception(f"Error al generar SQL de ajuste: {str(e)}")

    def adjust_table_structure(
        self,
        table_name: str,
        adjustment_sql: str
    ) -> None:
        """
        Ejecuta el SQL para ajustar la estructura de la tabla.
        
        Args:
            table_name: Nombre de la tabla a ajustar
            adjustment_sql: SQL para ajustar la estructura
        """
        try:
            conn = self.get_sql_server_connection()
            cursor = conn.cursor()
            
            # Ejecutar cada sentencia SQL por separado
            for sql in adjustment_sql.split(';'):
                if sql.strip():
                    cursor.execute(sql)
            
            conn.commit()
            logger.info(f"Estructura de la tabla {table_name} ajustada exitosamente")
            
        except Exception as e:
            logger.error(f"Error al ajustar estructura de la tabla: {str(e)}")
            raise Exception(f"Error al ajustar estructura de la tabla: {str(e)}")
        finally:
            if 'cursor' in locals():
                cursor.close()
            if 'conn' in locals():
                conn.close()

    async def validate_and_adjust_structure(
        self,
        bigquery_table: str,
        sql_server_table: str
    ) -> Dict[str, Any]:
        """
        Valida y ajusta la estructura de la tabla en SQL Server para que coincida con BigQuery.
        
        Args:
            bigquery_table: Nombre completo de la tabla en BigQuery
            sql_server_table: Nombre de la tabla en SQL Server
            
        Returns:
            Dict con el resultado de la operación
        """
        try:
            # Obtener estructuras de ambas tablas
            bigquery_columns = self.get_table_structure_from_bigquery(bigquery_table)
            sql_server_columns = self.get_table_structure_from_sql_server(sql_server_table)
            
            # Comparar estructuras
            comparison_result = self.compare_table_structures(bigquery_columns, sql_server_columns)
            
            if comparison_result['needs_adjustment']:
                logger.info(f"Se requieren ajustes en la estructura de la tabla {sql_server_table}")
                
                # Generar y ejecutar SQL de ajuste
                adjustment_sql = self.generate_adjustment_sql(sql_server_table, comparison_result)
                self.adjust_table_structure(sql_server_table, adjustment_sql)
                
                return {
                    "success": True,
                    "message": f"✅ Estructura de la tabla {sql_server_table} ajustada exitosamente",
                    "details": {
                        "adjustments_made": comparison_result,
                        "sql_executed": adjustment_sql
                    }
                }
            else:
                return {
                    "success": True,
                    "message": f"ℹ️ La estructura de la tabla {sql_server_table} ya coincide con BigQuery",
                    "details": None
                }
                
        except Exception as e:
            logger.error(f"Error en validación y ajuste de estructura: {str(e)}", exc_info=True)
            return {
                "success": False,
                "message": f"❌ Error: {str(e)}",
                "details": None
            } 