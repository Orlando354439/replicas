import asyncio
from typing import Dict, Any, List
from app_ingest.modelos import (
    BigQuerySourceConfig,
    MSSQLDestinationConfig,
    DatasetReplicationConfig,
    DatasetReplicationRequest
)
import logging
import json
logger = logging.getLogger(__name__)
from app_ingest.Datasets.ObtainTables import Autenticador_Credencial as Autenticador

class IngestDataset:
    CREDENTIALS_PATH = "/tmp/bigquery_credentials.json"
    
    def save_credentials_to_file(self, credentials_json: str) -> None:
        """Guarda las credenciales en un archivo temporal"""
        with open(self.CREDENTIALS_PATH, "w") as f:
            f.write(credentials_json)
        logger.info(f"Credenciales guardadas en {self.CREDENTIALS_PATH}")
    
    async def construct_bigquery_uri(self, source: BigQuerySourceConfig) -> str:
        try:
            # Obtener credenciales
            credentials_path = source.credentials_path
            
            # Construir la URI de BigQuery usando el formato correcto
            uri = f"bigquery://{source.ProjectId}/{source.Dataset}?credentials_path={credentials_path}&location={source.location}"
            logger.info(f"URI construida: {uri}")
            return uri
        except Exception as e:
            logger.error(f"Error al construir URI de BigQuery: {str(e)}")
            raise Exception(f"Error al construir URI of BigQuery: {str(e)}")

    async def construct_mssql_uri(self, dest: MSSQLDestinationConfig) -> str:
        try:
            credential = f'mssql://{dest.User}:{dest.Password}@{dest.Server}:{dest.Port}/{dest.Database}??driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes'
            logger.info(f"URI construida: {credential}")
            return credential
        except Exception as e:
            logger.error(f"Error al construir URI de MSSQL: {str(e)}")
            raise Exception(f"Error al construir URI de MSSQL: {str(e)}")
    
    async def process_dataset_replication(
        self, 
        source_id: BigQuerySourceConfig,
        destination_id: MSSQLDestinationConfig, 
        schema_naming: str, 
        yes: bool = True
        ) -> Dict[str, Any]:
        """
        Procesa la replicación de un dataset completo de forma asíncrona.
        """
        try:
            # Obtener tablas del dataset de origen
            tablas = await self.obtain_datasets_tables(source_id)
            
            if not tablas:
                return {
                    "status": "warning",
                    "details": "No se encontraron tablas para replicar en el dataset de origen."
                }
            
            # Ejecutar la replicación para todas las tablas
            source_uri = await self.construct_bigquery_uri(source_id)
            dest_uri = await self.construct_mssql_uri(destination_id)
            
            # Ejecutar replicación de todas las tablas
            tablas_results = await self.run_dataset_replication(
                source_uri, 
                dest_uri, 
                tablas, 
                schema_naming,
                yes
            )
            
            # Devolver resultados
            return {
                "dataset_name": source_id.Dataset,
                "status": "success",
                "tables_replicated": len(tablas),
                "tables_results": tablas_results
            }
            
        except Exception as e:
            return {
                "status": "error",
                "details": f"Error en la replicación del dataset: {str(e)}"
            }

    async def obtain_datasets_tables(self, source: BigQuerySourceConfig) -> List[str]:
        """
        Obtiene la lista de tablas en el dataset de origen especificado.
        """
        try:
            if source.type == "bigquery":
                datos_normalizados = {
                    'type': source.type,
                    'ProjectId': source.ProjectId,
                    'Dataset': source.Dataset,
                    'credentials_path': source.credentials_path,
                    'location': source.location
                }
                autenticador = Autenticador(datos_normalizados)
                tablas = autenticador.BQ_Autenticador()
                return tablas
            else:
                raise ValueError(f"Origen '{source.type}' no soportado para obtener tablas")
        except Exception as e:
            raise e

    async def run_dataset_replication(
        self,
        source_uri: str,
        dest_uri: str,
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
                # Determinar si la tabla comienza con números para usar backticks en BigQuery
                if tabla[0].isdigit():
                    source_table_query = f"query:select * from `{tabla}`"
                else:
                    source_table_query = f"query:select * from {tabla}"
                
                # Construir el comando para cada tabla
                cmd = [
                    "ingestr", "ingest",
                    "--source-uri", source_uri,
                    "--dest-uri", dest_uri,
                    "--dest-table", f"dbo.{tabla}",
                    "--source-table", source_table_query,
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