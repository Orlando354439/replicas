import asyncio
import logging
from typing import Dict, Any
from .credentials import CredentialsManager
from .validation import DataValidation

logger = logging.getLogger(__name__)

class IngestrExecutor:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.validator = DataValidation()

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
            dataset, table = table_name.split('.')
            # Mantener el caso exacto del dataset y la tabla
            return f"{dataset}.{table}"
        return table_name

    async def execute_ingestr(
        self,
        source_table: str,
        dest_table: str,
        schema_naming: str = "direct"
    ) -> Dict[str, Any]:
        """
        Ejecuta el comando de ingest para una tabla específica de forma asíncrona.
        
        Args:
            source_table: Nombre de la tabla origen
            dest_table: Nombre de la tabla destino
            schema_naming: Estrategia de nombrado de esquema
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Normalizar nombres de tablas
            source_table = self.normalize_table_name(source_table)
            dest_table = self.normalize_table_name(dest_table)
            
            # Obtener las URIs de los secretos
            bigquery_credentials = self.credentials_manager.get_secret(self.credentials_manager.BIGQUERY_SECRET_ID)
            source_uri = self.credentials_manager.construct_bigquery_uri(bigquery_credentials)
            dest_uri = self.credentials_manager.get_secret(self.credentials_manager.MSSQL_SECRET_ID)

            # Obtener las columnas de la tabla
            client = self.credentials_manager.get_bigquery_client()
            table = client.get_table(source_table)
            # Filtrar columnas que no comienzan con '_'
            columns = [field.name for field in table.schema if not field.name.startswith('_')]
            #for field in schema if not field.name.startswith('_')
            columns_str = ", ".join(columns)

            # Construir el comando base
            cmd = [
                "ingestr", "ingest",
                "--yes",
                "--source-uri", source_uri,
                "--dest-uri", dest_uri,
                "--incremental-strategy", "replace"
            ]
            
            # Agregar la tabla de origen como query con columnas específicas
            if source_table:
                cmd.extend(["--source-table", source_table])
            
            # Agregar la tabla de destino
            if dest_table:
                cmd.extend(["--dest-table", dest_table])
            
            # Agregar schema naming si se especifica
            if schema_naming:
                cmd.extend(["--schema-naming", schema_naming])
            
            logger.info(f"Ejecutando comando ingestr con los siguientes parámetros:")
            logger.info(f"  - source_uri: {source_uri}")
            logger.info(f"  - dest_uri: {dest_uri}")
            logger.info(f"  - source_table: {source_table}")
            logger.info(f"  - dest_table: {dest_table}")
            logger.info(f"  - schema_naming: {schema_naming}")
            logger.info(f"  - columns: {columns_str}")
            logger.info(f"Comando completo: {' '.join(cmd)}")
            
            # Ejecutar el comando de forma asíncrona
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            
            logger.info("Comando ingestr iniciado, esperando resultado...")
            stdout, stderr = await process.communicate()
            
            if process.returncode == 0:
                logger.info("Comando ingestr ejecutado exitosamente")
                logger.debug(f"Salida estándar: {stdout.decode() if stdout else 'No hay salida'}")
                
                # Realizar validaciones después de la replicación
                validation_result = self.validator.validate_replication(source_table, dest_table)
                
                if not validation_result["success"]:
                    logger.warning("Validaciones fallaron después de la replicación")
                    return {
                        "success": False,
                        "message": "❌ Replicación completada pero las validaciones fallaron",
                        "details": validation_result
                    }
                
                return {
                    "success": True,
                    "message": "✅ Replicación exitosa y validaciones pasadas",
                    "details": {
                        "replication": stdout.decode() if stdout else None,
                        "validation": validation_result
                    }
                }
            else:
                error_msg = stderr.decode() if stderr else "Error desconocido"
                logger.error(f"Error en la ejecución de ingestr: {error_msg}")
                return {
                    "success": False,
                    "message": f"❌ Error en la replicación: {error_msg}",
                    "details": error_msg
                }
                
        except Exception as e:
            logger.error(f"Error inesperado al ejecutar ingestr: {str(e)}", exc_info=True)
            return {
                "success": False,
                "message": f"❌ Error inesperado: {str(e)}",
                "details": None
            } 