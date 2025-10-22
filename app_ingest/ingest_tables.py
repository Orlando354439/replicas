import logging
from typing import Dict, Any
from .modules.credentials import CredentialsManager
from .modules.ingestr_executor import IngestrExecutor

logger = logging.getLogger(__name__)

class IngestTables:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.ingestr_executor = IngestrExecutor()

    async def replicate(
        self,
        source_project: str,
        source_dataset: str,
        source_table: str,
        dest_server: str,
        dest_database: str,
        dest_table: str,
        schema_naming: str = "direct"
    ) -> Dict[str, Any]:
        """
        Ejecuta el comando de ingest para una tabla específica de forma asíncrona.
        
        Args:
            source_project: Proyecto de BigQuery origen
            source_dataset: Dataset de BigQuery origen
            source_table: Nombre de la tabla origen
            dest_server: Nombre del servidor SQL Server destino
            dest_database: Nombre de la base de datos SQL Server destino
            dest_table: Nombre de la tabla destino
            reference_table: Tabla de referencia en SQL Server para obtener la estructura (opcional)
            schema_naming: Estrategia de nombrado de esquema
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Construir el nombre completo de la tabla origen
            full_source_table = f"{source_project}.{source_dataset}.{source_table}"

            # Ejecutar ingestr
            ingestr_result = await self.ingestr_executor.execute_ingestr(
                source_project=source_project,
                source_dataset=source_dataset,
                source_table=source_table,
                dest_server=dest_server,
                dest_database=dest_database,
                dest_table=dest_table,
                schema_naming=schema_naming
            )
            
            if not ingestr_result["success"]:
                return ingestr_result

            # Solo validar y ajustar la estructura si se proporciona una tabla de referenci
            return {
                "success": True,
                "message": "✅ Replicación exitosa",
                "details": {
                    "ingestr_output": ingestr_result["details"]
                }
            }
                
        except Exception as e:
            logger.error(f"Error inesperado al ejecutar ingestr: {str(e)}", exc_info=True)
            return {
                "success": False,
                "message": f"❌ Error inesperado: {str(e)}",
                "details": None
            } 