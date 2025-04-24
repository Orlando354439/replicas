import asyncio
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)

class IngestTables:
    async def replicate(
        self,
        source_uri: str,
        dest_uri: str,
        source_table: str,
        dest_table: str,
        schema_naming: str = "direct"
    ) -> Dict[str, Any]:
        """
        Ejecuta el comando de ingest para una tabla específica de forma asíncrona.
        
        Args:
            source_uri: URI de conexión origen
            dest_uri: URI de conexión destino
            source_table: Nombre de la tabla origen
            dest_table: Nombre de la tabla destino
            schema_naming: Estrategia de nombrado de esquema
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Construir el comando base
            cmd = [
                "ingestr", "ingest",
                "--yes",
                "--source-uri", source_uri,
                "--dest-uri", dest_uri,
            ]
            
            # Agregar la tabla de origen como query
            if source_table:
                cmd.extend(["--source-table", f"query:select * from {source_table}"])
            
            # Agregar la tabla de destino solo si no es MSSQL
            # if not dest_uri.startswith("mssql://"):
            #     if dest_table:
            #         cmd.extend(["--dest-table", dest_table])
            
            # Agregar schema naming si se especifica
            if schema_naming:
                cmd.extend(["--schema-naming", schema_naming])
            
            logger.info(f"Ejecutando comando ingestr con los siguientes parámetros:")
            logger.info(f"  - source_uri: {source_uri}")
            logger.info(f"  - dest_uri: {dest_uri}")
            logger.info(f"  - source_table: {source_table}")
            logger.info(f"  - dest_table: {dest_table}")
            logger.info(f"  - schema_naming: {schema_naming}")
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
                return {
                    "success": True,
                    "message": "✅ Replicación exitosa",
                    "details": stdout.decode() if stdout else None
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