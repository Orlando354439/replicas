import asyncio
from typing import Dict, Any, List
from app_ingest.modelos import (
    BigQuerySourceConfig,
    MSSQLDestinationConfig,
    DatasetReplicationConfig,
    DatasetReplicationRequest
)
from app_ingest.Datasets.ObtainTables import Autenticador_Credencial as Autenticador

class IngestDataset:
    async def process_dataset_replication(self, request: DatasetReplicationRequest) -> Dict[str, Any]:
        """
        Procesa la replicación de un dataset completo de forma asíncrona.
        """
        try:
            # Obtener tablas del dataset de origen
            tablas = await self.obtain_datasets_tables(request)
            
            if not tablas:
                return {
                    "status": "warning",
                    "details": "No se encontraron tablas para replicar en el dataset de origen."
                }
            
            # Ejecutar la replicación para todas las tablas
            source_config = request.dataset_replications[0].Source.dict()
            dest_config = request.dataset_replications[0].Destination.dict()
            
            # Configurar parámetros adicionales
            schema_naming = request.dataset_replications[0].schema_naming
            yes = request.dataset_replications[0].yes
            
            # Ejecutar replicación de todas las tablas
            tablas_results = await self.run_dataset_replication(
                source_config, 
                dest_config, 
                tablas, 
                schema_naming,
                yes
            )
            
            # Devolver resultados
            return {
                "dataset_name": source_config.get("Dataset") or source_config.get("Database"),
                "status": "success",
                "tables_replicated": len(tablas),
                "tables_results": tablas_results
            }
            
        except Exception as e:
            return {
                "status": "error",
                "details": f"Error en la replicación del dataset: {str(e)}"
            }

    async def obtain_datasets_tables(self, request: DatasetReplicationRequest) -> List[str]:
        """
        Obtiene la lista de tablas en el dataset de origen especificado.
        """
        try:
            # Verificar que exista al menos una configuración de dataset
            if not request.dataset_replications or len(request.dataset_replications) == 0:
                raise ValueError("No se ha proporcionado ninguna configuración de dataset en la solicitud")
                
            # Normalizar los datos según el tipo de origen
            if request.dataset_replications[0].Source.type == "bigquery":
                datos_normalizados = {
                    'type': request.dataset_replications[0].Source.type,
                    'ProjectId': request.dataset_replications[0].Source.ProjectId,
                    'Dataset': request.dataset_replications[0].Source.Dataset,
                    'credentials_path': request.dataset_replications[0].Source.credentials_path,
                    'location': request.dataset_replications[0].Source.location
                }
                autenticador = Autenticador(datos_normalizados)
                tablas = autenticador.BQ_Autenticador()
                return tablas

            else:
                raise ValueError(f"Origen '{request.dataset_replications[0].Source.type}' no soportado para obtener tablas")
        except Exception as e:
            raise e

    async def run_dataset_replication(
        self,
        source_config: Dict[str, Any],
        dest_config: Dict[str, Any],
        tablas: List[str],
        schema_naming: str = "direct",
        yes: bool = True
    ) -> List[Dict[str, Any]]:
        """
        Ejecuta la replicación de todas las tablas del dataset.
        """
        results = []
        for tabla in tablas:
            try:
                # Construir el comando para cada tabla
                cmd = [
                    "ingestr", "ingest",
                    "--source-uri", self._build_source_uri(source_config),
                    "--dest-uri", dest_config["uri"],
                    "--dest-table", f"{dest_config['table']}.{tabla}",
                    "--source-table", f"query:select * from {tabla}",
                    "--schema-naming", schema_naming
                ]
                
                if yes:
                    cmd.append("--yes")
                
                # Ejecutar el comando de forma asíncrona
                process = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE
                )
                
                stdout, stderr = await process.communicate()
                
                if process.returncode == 0:
                    results.append({
                        "table": tabla,
                        "status": "success",
                        "details": stdout.decode() if stdout else None
                    })
                else:
                    results.append({
                        "table": tabla,
                        "status": "error",
                        "details": stderr.decode() if stderr else "Error desconocido"
                    })
                    
            except Exception as e:
                results.append({
                    "table": tabla,
                    "status": "error",
                    "details": str(e)
                })
                
        return results

    def _build_source_uri(self, source_config: Dict[str, Any]) -> str:
        """
        Construye la URI de origen según el tipo de configuración.
        """
        if source_config["type"] == "bigquery":
            return f"bigquery://{source_config['ProjectId']}/{source_config['Dataset']}"
        else:
            return source_config["uri"] 