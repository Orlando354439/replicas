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
            full_table_id = f"{table_info['project']}.{table_info['dataset']}.{table_info['table']}"
            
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
        Siempre busca en DLSAPsbx.MSWSch independientemente del esquema en table_name.
        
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
                FROM DLSAPsbx.sys.columns c
                INNER JOIN DLSAPsbx.sys.types t ON c.user_type_id = t.user_type_id
                INNER JOIN DLSAPsbx.sys.tables tb ON c.object_id = tb.object_id
                INNER JOIN DLSAPsbx.sys.schemas s ON tb.schema_id = s.schema_id
                WHERE s.name = ? AND tb.name = ?
                ORDER BY c.column_id
            """
            
            # Ejecutar consulta usando el nuevo conector
            results = self.sql_connector.execute_query(query, params=[schema, table])
            
            if not results:
                logger.warning(f"No se encontró la tabla {table} en el esquema {schema} de la base de datos DLSAPsbx")
                raise Exception(f"Tabla {table} no encontrada en el esquema {schema} de la base de datos DLSAPsbx")
            
            logger.info(f"Estructura obtenida exitosamente para la tabla {schema}.{table} en DLSAPsbx")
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
        Genera el SQL necesario para ajustar la estructura de la vista.
        
        Args:
            table_name: Nombre de la tabla a ajustar
            comparison_result: Resultado de la comparación de estructuras
            
        Returns:
            str: SQL para ajustar la estructura
        """
        try:
            sql_statements = []
            
            # No se realizan operaciones ALTER TABLE en la tabla original
            # Los ajustes se realizan en la vista
            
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
            IF NOT EXISTS (SELECT * FROM DLSAPsbx.sys.tables t 
                         INNER JOIN DLSAPsbx.sys.schemas s ON t.schema_id = s.schema_id 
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
        sql_server_table: str
    ) -> Dict[str, Any]:
        """
        Valida si la tabla de BigQuery está vacía y crea la estructura en SQL Server si es necesario.
        Este método se usa para el escenario de CREATE TABLE, donde no se necesita MERGE.
        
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

    async def validate_and_adjust_structure(
        self,
        bigquery_table: str,
        sql_server_table: str
    ) -> Dict[str, Any]:
        """
        Valida y ajusta la estructura de la tabla en SQL Server siguiendo el flujo:
        1. Obtiene la estructura de la tabla destino
        2. Crea una vista con el casting correcto de tipos y columnas faltantes
        3. Crea el stored procedure de MERGE
        4. Ejecuta el MERGE para sincronizar los datos
        
        Args:
            bigquery_table: Nombre completo de la tabla en BigQuery
            sql_server_table: Nombre de la tabla en SQL Server
            
        Returns:
            Dict con el resultado de la operación
        """
        try:
            # Normalizar nombres de tablas
            sql_server_table = self.normalize_table_name(sql_server_table)
            
            # 1. Obtener estructura desde SQL Server (tabla destino)
            sql_server_columns = self.get_table_structure_from_sql_server(sql_server_table)
            
            if not sql_server_columns:
                return {
                    "success": False,
                    "message": f"❌ Error: No se pudo obtener la estructura de la tabla {sql_server_table} en SQL Server",
                    "details": None
                }
            
            # 2. Crear vista con casting de tipos y columnas faltantes
            target_table = sql_server_table.split('.')[-1]  # Obtener solo el nombre de la tabla sin esquema
            view_sql = self.create_view_with_casting(sql_server_table, target_table)
            
            # Ejecutar la creación de la vista
            self.sql_connector.execute_non_query(view_sql)
            logger.info(f"Vista creada exitosamente para la tabla {target_table}")
            
            # 3. Crear stored procedure de MERGE
            source_schema = sql_server_table.split('.')[0]
            sp_name = f"sp_Merge_{target_table}"
            self.create_merge_procedure(sql_server_table, target_table)
            logger.info(f"Stored procedure de MERGE creado exitosamente para la tabla {target_table}")
            
            # 4. Ejecutar el MERGE
            merge_sql = f"EXEC [{source_schema}].[{sp_name}]"
            self.sql_connector.execute_non_query(merge_sql)
            logger.info(f"MERGE ejecutado exitosamente para la tabla {target_table}")
            
            return {
                "success": True,
                "message": f"✅ Proceso completado: Vista creada, MERGE generado y ejecutado",
                "details": {
                    "source_table": sql_server_table,
                    "target_table": f"DLSAPsbx.MSWSch.{target_table}",
                    "columns": len(sql_server_columns),
                    "view_sql": view_sql,
                    "merge_sql": merge_sql,
                    "steps_completed": [
                        "Estructura obtenida de SQL Server",
                        "Vista creada con casting de tipos",
                        "Stored procedure de MERGE generado",
                        "MERGE ejecutado exitosamente"
                    ]
                }
            }
                
        except Exception as e:
            logger.error(f"Error en validación y ajuste de estructura: {str(e)}", exc_info=True)
            return {
                "success": False,
                "message": f"❌ Error: {str(e)}",
                "details": None
            }

    def generate_merge_procedure(self, source_table: str, target_table: str) -> str:
        """
        Genera un stored procedure para hacer MERGE desde una tabla origen hacia DLSAPsbx.MSWSch.
        
        Args:
            source_table: Nombre de la tabla origen en formato 'esquema.tabla'
            target_table: Nombre de la tabla destino (sin esquema, se usará MSWSch)
            
        Returns:
            str: SQL para crear el stored procedure
        """
        try:
            # Normalizar nombres de tablas
            source_table = self.normalize_table_name(source_table)
            source_schema, source_table_name = source_table.split('.')
            
            # Obtener la estructura de la tabla para construir las columnas
            columns = self.get_table_structure_from_sql_server(f"MSWSch.{target_table}")
            
            # Construir la lista de columnas para el MERGE
            column_list = [f"[{col['column_name']}]" for col in columns]
            column_list_str = ", ".join(column_list)
            
            # Construir la lista de columnas para el UPDATE
            update_columns = [f"target.[{col['column_name']}] = source.[{col['column_name']}]" 
                            for col in columns]
            update_columns_str = ", ".join(update_columns)
            
            # Construir la lista de columnas para el INSERT
            insert_columns = [f"[{col['column_name']}]" for col in columns]
            insert_columns_str = ", ".join(insert_columns)
            
            # Construir la lista de valores para el INSERT
            insert_values = [f"source.[{col['column_name']}]" for col in columns]
            insert_values_str = ", ".join(insert_values)
            
            # Construir el stored procedure
            sp_name = f"sp_Merge_{target_table}"
            sp_sql = f"""
            CREATE OR ALTER PROCEDURE [{source_schema}].[{sp_name}]
            AS
            BEGIN
                SET NOCOUNT ON;
                
                MERGE DLSAPsbx.[MSWSch].[{target_table}] AS target
                USING [{source_schema}].[{source_table_name}] AS source
                ON target.[{columns[0]['column_name']}] = source.[{columns[0]['column_name']}]
                WHEN MATCHED THEN
                    UPDATE SET
                        {update_columns_str}
                WHEN NOT MATCHED BY TARGET THEN
                    INSERT ({insert_columns_str})
                    VALUES ({insert_values_str})
                WHEN NOT MATCHED BY SOURCE THEN
                    DELETE;
            END
            """
            
            logger.info(f"Stored procedure {sp_name} generado exitosamente")
            return sp_sql
            
        except Exception as e:
            logger.error(f"Error al generar stored procedure de MERGE: {str(e)}")
            raise Exception(f"Error al generar stored procedure de MERGE: {str(e)}")

    def create_merge_procedure(self, source_table: str, target_table: str) -> None:
        """
        Crea el stored procedure para hacer MERGE desde una tabla origen hacia DLSAPsbx.MSWSch.
        
        Args:
            source_table: Nombre de la tabla origen en formato 'esquema.tabla'
            target_table: Nombre de la tabla destino (sin esquema, se usará MSWSch)
        """
        try:
            # Generar el SQL del stored procedure
            sp_sql = self.generate_merge_procedure(source_table, target_table)
            
            # Ejecutar la creación del stored procedure
            self.sql_connector.execute_non_query(sp_sql)
            
            logger.info(f"Stored procedure creado exitosamente para MERGE de {source_table} a DLSAPsbx.MSWSch.{target_table}")
            
        except Exception as e:
            logger.error(f"Error al crear stored procedure de MERGE: {str(e)}")
            raise Exception(f"Error al crear stored procedure de MERGE: {str(e)}")

    def create_view_with_casting(self, source_table: str, target_table: str) -> str:
        """
        Crea una vista que hace casting de tipos de datos y agrega columnas faltantes.
        Los tipos de datos deben coincidir exactamente con la tabla destino.
        
        Args:
            source_table: Nombre de la tabla origen en formato 'esquema.tabla'
            target_table: Nombre de la tabla destino (sin esquema, se usará MSWSch)
            
        Returns:
            str: SQL para crear la vista
        """
        try:
            # Normalizar nombres de tablas
            source_table = self.normalize_table_name(source_table)
            source_schema, source_table_name = source_table.split('.')
            
            # Obtener la estructura de la tabla destino para saber los tipos correctos
            target_columns = self.get_table_structure_from_sql_server(f"MSWSch.{target_table}")
            
            # Construir la lista de columnas con casting
            column_castings = []
            for col in target_columns:
                col_name = col['column_name']
                col_type = col['data_type']
                
                try:
                    # Determinar el casting apropiado según el tipo de dato
                    if col_type in ('varchar', 'nvarchar', 'char', 'nchar'):
                        # Para strings, usar COALESCE para manejar NULLs y convertir a string
                        cast_expr = f"CAST(COALESCE(CAST(source.[{col_name}] AS VARCHAR(MAX)), '') AS {col_type}({col['max_length']})) AS [{col_name}]"
                    elif col_type in ('decimal', 'numeric'):
                        # Para decimales, usar TRY_CAST para manejar errores de conversión
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}({col['precision']}, {col['scale']})), 0) AS {col_type}({col['precision']}, {col['scale']})) AS [{col_name}]"
                    elif col_type == 'datetime2':
                        # Para fechas, usar TRY_CAST para manejar errores de conversión
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), GETDATE()) AS {col_type}) AS [{col_name}]"
                    elif col_type == 'bit':
                        # Para booleanos, usar TRY_CAST para manejar errores de conversión
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), 0) AS {col_type}) AS [{col_name}]"
                    elif col_type == 'int':
                        # Para enteros, usar TRY_CAST con el tipo exacto
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), 0) AS {col_type}) AS [{col_name}]"
                    elif col_type == 'bigint':
                        # Para enteros grandes, usar TRY_CAST con el tipo exacto
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), 0) AS {col_type}) AS [{col_name}]"
                    elif col_type == 'float':
                        # Para flotantes, usar TRY_CAST con el tipo exacto
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), 0.0) AS {col_type}) AS [{col_name}]"
                    elif col_type == 'money':
                        # Para dinero, usar TRY_CAST con el tipo exacto
                        cast_expr = f"CAST(COALESCE(TRY_CAST(source.[{col_name}] AS {col_type}), 0) AS {col_type}) AS [{col_name}]"
                    else:
                        # Para otros tipos, intentar un cast directo con NULL como fallback
                        cast_expr = f"CAST(COALESCE(source.[{col_name}], NULL) AS {col_type}) AS [{col_name}]"
                    
                    column_castings.append(cast_expr)
                    logger.info(f"Columna {col_name} configurada con tipo {col_type}")
                    
                except Exception as col_error:
                    logger.error(f"Error al configurar columna {col_name} con tipo {col_type}: {str(col_error)}")
                    # Agregar la columna con un cast más seguro
                    safe_cast = f"CAST(COALESCE(source.[{col_name}], NULL) AS {col_type}) AS [{col_name}]"
                    column_castings.append(safe_cast)
                    logger.warning(f"Usando cast seguro para columna {col_name}: {safe_cast}")
            
            # Construir la vista
            view_name = f"v_{target_table}"
            view_sql = f"""
            CREATE OR ALTER VIEW [{source_schema}].[{view_name}]
            AS
            SELECT
                {', '.join(column_castings)}
            FROM [{source_schema}].[{source_table_name}] AS source
            """
            
            logger.info(f"Vista {view_name} generada exitosamente con {len(column_castings)} columnas")
            return view_sql
            
        except Exception as e:
            logger.error(f"Error al generar vista con casting: {str(e)}")
            raise Exception(f"Error al generar vista con casting: {str(e)}") 