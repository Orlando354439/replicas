import logging
from typing import Dict, List, Any
from sqlalchemy import text, inspect
from .credentials import CredentialsManager
from ..utils.sql_connector import SQLServerConnector

logger = logging.getLogger(__name__)

class TableStructureManager:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.sql_connector = SQLServerConnector(use_secret=True)

    def get_bigquery_table_info(self, table_id: str) -> Dict[str, str]:
        """
        Extrae la información de la tabla de BigQuery.
        
        Args:
            table_id: Nombre de la tabla en formato 'dataset.tabla' o 'proyecto.dataset.tabla'
            
        Returns:
            Dict con la información de la tabla
        """
        try:
            # Si el nombre contiene un punto, separar los componentes
            parts = table_id.split('.')
            
            if len(parts) == 2:
                # Formato: dataset.tabla
                dataset, table = parts
                return {
                    'project': 'datawarehouse-414323',
                    'dataset': dataset,
                    'table': table
                }
            elif len(parts) == 3:
                # Formato: proyecto.dataset.tabla
                project, dataset, table = parts
                return {
                    'project': project,
                    'dataset': dataset,
                    'table': table
                }
            else:
                raise Exception(f"Formato de tabla inválido: {table_id}")
                
        except Exception as e:
            logger.error(f"Error al extraer información de tabla BigQuery: {str(e)}")
            raise Exception(f"Error al extraer información de tabla BigQuery: {str(e)}")

    def get_table_structure_from_bigquery(self, table_id: str) -> List[Dict]:
        """
        Obtiene la estructura de una tabla desde BigQuery.
        
        Args:
            table_id: Nombre de la tabla en formato 'dataset.tabla' o 'proyecto.dataset.tabla'
            
        Returns:
            List[Dict]: Lista de columnas con sus propiedades
        """
        try:
            # Obtener información de la tabla
            table_info = self.get_bigquery_table_info(table_id)
            full_table_id = f"{table_info['project']}.{table_info['dataset'].lower()}.{table_info['table']}"
            
            client = self.credentials_manager.get_bigquery_client()
            table = client.get_table(full_table_id)
            columns = []
            
            for field in table.schema:
                column = {
                    'name': field.name,
                    'type': field.field_type,
                    'mode': field.mode,
                    'description': field.description
                }
                columns.append(column)
            
            logger.info(f"Estructura obtenida para la tabla {full_table_id} en BigQuery")
            return columns
        except Exception as e:
            logger.error(f"Error al obtener estructura de tabla desde BigQuery: {str(e)}")
            raise Exception(f"Error al obtener estructura de tabla desde BigQuery: {str(e)}")

    def normalize_table_name(self, table_name: str) -> str:
        """
        Normaliza el nombre de la tabla para asegurar consistencia en mayúsculas/minúsculas.
        
        Args:
            table_name: Nombre de la tabla a normalizar
            
        Returns:
            str: Nombre de tabla normalizado
        """
        # Si el nombre contiene un punto, separar esquema y tabla
        if '.' in table_name:
            schema, table = table_name.split('.')
            # Mantener el esquema en mayúsculas
            schema = schema.upper()
            # La tabla debe coincidir exactamente con el nombre en SQL Server
            return f"{schema}.{table}"
        return table_name

    def get_table_structure_from_sql_server(self, table_name: str) -> List[Dict]:
        """
        Obtiene la estructura de una tabla desde SQL Server.
        Siempre busca en datalake.MSWSch independientemente del esquema en table_name.
        
        Args:
            table_name: Nombre de la tabla en formato 'esquema.tabla'
            
        Returns:
            List[Dict]: Lista de columnas con sus propiedades
        """
        try:
            # Normalizar el nombre de la tabla
            table_name = self.normalize_table_name(table_name)
            
            # Separar esquema y nombre de tabla, pero solo usamos el nombre de la tabla
            _, table = table_name.split('.')
            
            # Siempre usar MSWSch para buscar la estructura
            schema = 'MSWSch'
            
            # Consulta para obtener la estructura de la tabla
            query = """
                SELECT 
                    c.name AS column_name,
                    t.name AS data_type,
                    c.max_length,
                    c.precision,
                    c.scale,
                    c.is_nullable
                FROM datalake.sys.columns c
                INNER JOIN datalake.sys.types t ON c.user_type_id = t.user_type_id
                INNER JOIN datalake.sys.tables tb ON c.object_id = tb.object_id
                INNER JOIN datalake.sys.schemas s ON tb.schema_id = s.schema_id
                WHERE s.name = ? AND tb.name = ?
                ORDER BY c.column_id
            """
            
            # Ejecutar consulta usando el nuevo conector
            results = self.sql_connector.execute_query(query, params=[schema, table])
            
            if not results:
                logger.warning(f"No se encontró la tabla {table} en el esquema {schema} de la base de datos datalake")
                raise Exception(f"Tabla {table} no encontrada en el esquema {schema} de la base de datos datalake")
            
            logger.info(f"Estructura obtenida exitosamente para la tabla {schema}.{table} en datalake")
            return results
            
        except Exception as e:
            logger.error(f"Error al obtener estructura de tabla desde SQL Server para {table_name}: {str(e)}")
            raise Exception(f"Error al obtener estructura de tabla desde SQL Server para {table_name}: {str(e)}")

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
            
        
            missing_columns = [col for col in source_columns if col['name'] not in target_dict]
            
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

    def adjust_table_structure(self, table_name: str, adjustment_sql: str) -> None:
        """Ejecuta el SQL para ajustar la estructura de la tabla."""
        try:
            # Ejecutar cada sentencia SQL por separado usando el nuevo conector
            for sql in adjustment_sql.split(';'):
                if sql.strip():
                    self.sql_connector.execute_non_query(sql)
            
            logger.info(f"Estructura de la tabla {table_name} ajustada exitosamente")
            
        except Exception as e:
            logger.error(f"Error al ajustar estructura de la tabla: {str(e)}")
            raise Exception(f"Error al ajustar estructura de la tabla: {str(e)}")

    def check_bigquery_table_empty(self, table_id: str) -> bool:
        """
        Verifica si una tabla de BigQuery está vacía.
        
        Args:
            table_id: Nombre de la tabla en formato 'dataset.tabla' o 'proyecto.dataset.tabla'
            
        Returns:
            bool: True si la tabla está vacía, False en caso contrario
        """
        try:
            # Obtener información de la tabla
            table_info = self.get_bigquery_table_info(table_id)
            full_table_id = f"{table_info['project']}.{table_info['dataset']}.{table_info['table']}"
            
            client = self.credentials_manager.get_bigquery_client()
            query = f"SELECT COUNT(*) as count FROM `{full_table_id}`"
            query_job = client.query(query)
            results = query_job.result()
            row = next(iter(results))
            return row.count == 0
        except Exception as e:
            logger.error(f"Error al verificar tabla en BigQuery: {str(e)}")
            raise Exception(f"Error al verificar tabla en BigQuery: {str(e)}")

    def create_table_in_sql_server(self, table_name: str, columns: List[Dict]) -> None:
        """
        Crea una tabla en SQL Server con la estructura especificada.
        Crea la tabla en el esquema especificado en table_name.
        
        Args:
            table_name: Nombre completo de la tabla en formato 'esquema.tabla'
            columns: Lista de columnas con sus propiedades
        """
        try:
            # Normalizar el nombre de la tabla
            table_name = self.normalize_table_name(table_name)
            
            # Separar esquema y nombre de tabla
            schema, table = table_name.split('.')
            
            # Construir la definición de columnas
            column_definitions = []
            for col in columns:
                col_def = f"[{col['column_name']}] {col['data_type']}"
                
                # Agregar longitud/precisión/scale según el tipo de dato
                if col['data_type'] in ('varchar', 'nvarchar', 'char', 'nchar'):
                    col_def += f"({col['max_length']})"
                elif col['data_type'] in ('decimal', 'numeric'):
                    col_def += f"({col['precision']}, {col['scale']})"
                
                # Agregar NULL/NOT NULL
                col_def += " NULL" if col['is_nullable'] else " NOT NULL"
                
                column_definitions.append(col_def)
            
            # Construir y ejecutar el CREATE TABLE
            create_table_sql = f"""
            IF NOT EXISTS (SELECT * FROM datalake.sys.tables t 
                         INNER JOIN datalake.sys.schemas s ON t.schema_id = s.schema_id 
                         WHERE s.name = '{schema}' AND t.name = '{table}')
            CREATE TABLE [{schema}].[{table}] (
                {', '.join(column_definitions)}
            )
            """
            
            self.sql_connector.execute_non_query(create_table_sql)
            logger.info(f"Tabla {schema}.{table} creada exitosamente en SQL Server")
            
        except Exception as e:
            logger.error(f"Error al crear tabla en SQL Server: {str(e)}")
            raise Exception(f"Error al crear tabla en SQL Server: {str(e)}")

    async def validate_and_create_structure(
        self,
        bigquery_table: str,
        sql_server_table: str,
        sql_server: str
    ) -> Dict[str, Any]:
        """
        Valida si la tabla de BigQuery está vacía y crea la estructura en SQL Server si es necesario.
        
        Args:
            bigquery_table: Nombre completo de la tabla en BigQuery
            sql_server_table: Nombre de la tabla en SQL Server
            sql_server: Nombre del servidor SQL Server
            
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

    async def validate_and_adjust_structure(
        self,
        bigquery_table: str,
        sql_server_table: str,
        sql_server: str
    ) -> Dict[str, Any]:
        """
        Valida y ajusta la estructura de la tabla en SQL Server para que coincida con BigQuery.
        
        Args:
            bigquery_table: Nombre completo de la tabla en BigQuery
            sql_server_table: Nombre de la tabla en SQL Server
            sql_server: Nombre del servidor SQL Server
            
        Returns:
            Dict con el resultado de la operación
        """
        try:
            # Normalizar nombres de tablas
            bigquery_table = self.normalize_table_name(bigquery_table)
            sql_server_table = self.normalize_table_name(sql_server_table)
            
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