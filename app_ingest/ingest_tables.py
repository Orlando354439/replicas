import logging
from typing import Dict, Any, Optional
from .modules.credentials import CredentialsManager
from .modules.table_structure import TableStructureManager
from .modules.ingestr_executor import IngestrExecutor

logger = logging.getLogger(__name__)

class IngestTables:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.table_structure_manager = TableStructureManager()
        self.ingestr_executor = IngestrExecutor()

    async def replicate(
        self,
        source_project: str,
        source_dataset: str,
        source_table: str,
        dest_server: str,
        dest_database: str,
        dest_table: str,
        reference_table: Optional[str] = None,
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
            
            # Solo validar y crear estructura si se proporciona una tabla de referencia
            if reference_table:
                # Primero validar si la tabla está vacía y crear estructura si es necesario
                structure_result = await self.table_structure_manager.validate_and_create_structure(
                    bigquery_table=full_source_table,
                    sql_server_table=reference_table,
                    sql_server=dest_server,
                    sql_database=dest_database
                )    
                if not structure_result["success"]:
                    return structure_result
                    
                # Si la tabla está vacía y se creó la estructura, no es necesario ejecutar ingestr
                if structure_result["details"] is not None:
                    return structure_result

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

            # Solo validar y ajustar la estructura si se proporciona una tabla de referencia
            if reference_table:
                # Validar y ajustar la estructura antes del merge
                validation_result = await self.table_structure_manager.validate_and_adjust_structure(
                    bigquery_table=full_source_table,
                    sql_server_table=reference_table,
                    sql_server=dest_server,
                    sql_database=dest_database
                )
                
                if not validation_result["success"]:
                    return validation_result
                
                return {
                    "success": True,
                    "message": "✅ Replicación y validación de estructura exitosas",
                    "details": {
                        "ingestr_output": ingestr_result["details"],
                        "structure_validation": validation_result
                    }
                }
            else:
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