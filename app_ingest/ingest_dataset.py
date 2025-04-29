import asyncio
from typing import Dict, Any, List, Optional
from app_ingest.Datasets.ObtainTables import Autenticador_Credencial as Autenticador
import tempfile
import os
import logging
import json
import shutil
from google.cloud import secretmanager
from app_ingest.modelos import (
    BigQuerySourceConfig,
    MSSQLDestinationConfig,
    DatasetReplicationConfig,
    DatasetReplicationRequest
)

logger = logging.getLogger(__name__)

class IngestDataset:
    def __init__(self):
        self.secret_client = secretmanager.SecretManagerServiceClient()
        # IDs de los secretos estáticos
        self.BIGQUERY_SECRET_ID = "projects/915975548656/secrets/datawarehouse/versions/latest"
        self.MSSQL_SECRET_ID = "projects/915975548656/secrets/DEAOFINET15/versions/latest"
        # Crear un directorio temporal para las credenciales
        self.temp_dir = tempfile.mkdtemp()
        self.CREDENTIALS_PATH = os.path.join(self.temp_dir, "dfor-prj-dev-ae187863db16.json")
        
    def get_secret(self, secret_id: str) -> str:
        """
        Obtiene un secreto de Secret Manager.
        
        Args:
            secret_id: ID del secreto en formato 'projects/{project_id}/secrets/{secret_id}/versions/{version}'
            
        Returns:
            str: Contenido del secreto
        """
        try:
            response = self.secret_client.access_secret_version(request={"name": secret_id})
            return response.payload.data.decode("UTF-8")
        except Exception as e:
            logger.error(f"Error al obtener el secreto: {str(e)}")
            raise Exception(f"Error al obtener el secreto: {str(e)}")

    def save_credentials_to_file(self, credentials_json: str) -> None:
        """
        Guarda las credenciales en un archivo.
        
        Args:
            credentials_json: JSON de credenciales
        """
        try:
            # Guardar las credenciales en el archivo
            with open(self.CREDENTIALS_PATH, 'w') as f:
                f.write(credentials_json)
            
            logger.info(f"Credenciales guardadas en: {self.CREDENTIALS_PATH}")
        except Exception as e:
            logger.error(f"Error al guardar credenciales: {str(e)}")
            raise Exception(f"Error al guardar credenciales: {str(e)}")
    
    def get_bigquery_uri(self, credentials_json: str) -> str:
        """
        Construye la URI de conexión para BigQuery.
        
        Args:
            credentials_json: JSON de credenciales de BigQuery
            
        Returns:
            str: URI de conexión formateada
        """
        try:
            credentials_info = json.loads(credentials_json)
            project_id = credentials_info.get('project_id', 'datawarehouse-414323')
            client_email = credentials_info.get('client_email', '')
            
            logger.info(f"Usando credenciales de BigQuery:")
            logger.info(f"  - Project ID: {project_id}")
            logger.info(f"  - Client Email: {client_email}")
            
            # Verificar que estamos usando la SA correcta
            if client_email != "data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com":
                logger.warning(f"SA incorrecta: {client_email}. Se esperaba: data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com")
            
            # Guardar las credenciales en un archivo
            self.save_credentials_to_file(credentials_json)
            
            # Construir la URI de BigQuery usando el formato correcto
            uri = f"bigquery://{project_id}?credentials_path={self.CREDENTIALS_PATH}&location=us-central1"
            logger.info(f"URI construida: {uri}")
            return uri
        except Exception as e:
            logger.error(f"Error al construir URI de BigQuery: {str(e)}")
            raise Exception(f"Error al construir URI of BigQuery: {str(e)}")
            
    async def obtain_datasets_tables(self, dataset_id: str, csv_file: Optional[str] = None) -> List[str]:
        """
        Obtiene la lista de tablas en el dataset de origen especificado.
        
        Args:
            dataset_id: Nombre del dataset en BigQuery
            csv_file: Nombre del archivo CSV con la lista de tablas (opcional)
            
        Returns:
            List[str]: Lista de tablas en el dataset
        """
        try:
            # Obtener las credenciales de BigQuery del Secret Manager
            bigquery_credentials = self.get_secret(self.BIGQUERY_SECRET_ID)
            
            # Guardar las credenciales en un archivo temporal
            self.save_credentials_to_file(bigquery_credentials)
            
            # Extraer la información del proyecto
            credentials_info = json.loads(bigquery_credentials)
            project_id = credentials_info.get('project_id', 'datawarehouse-414323')
            
            if csv_file:
                logger.info(f"Obteniendo tablas desde archivo CSV: {csv_file}")
            else:
                logger.info(f"Obteniendo tablas del dataset {dataset_id} en proyecto {project_id}")
            
            # Crear un diccionario con la información necesaria para el Autenticador
            datos_normalizados = {
                'type': "bigquery",
                'ProjectId': project_id,
                'Dataset': dataset_id,
                'credentials_path': self.CREDENTIALS_PATH,
                'location': "us-central1"
            }
            
            # Agregar el nombre del archivo CSV si se proporciona
            if csv_file:
                datos_normalizados['csv_file'] = csv_file
            
            # Usar el Autenticador existente para obtener las tablas
            autenticador = Autenticador(datos_normalizados)
            tablas = autenticador.BQ_Autenticador()
            
            logger.info(f"Se encontraron {len(tablas)} tablas {'en el archivo CSV' if csv_file else 'en el dataset ' + dataset_id}")
            return tablas
        except Exception as e:
            logger.error(f"Error al obtener tablas: {str(e)}")
            raise e

    async def construct_bigquery_uri(self, credentials_json) -> str:
        """
        Construye la URI de conexión para BigQuery utilizando Secret Manager.
        
        Args:
            source: Configuración de origen de BigQuery
            
        Returns:
            str: URI de conexión formateada
        """
        try:
            credentials_info = json.loads(credentials_json)
            project_id = credentials_info.get('project_id', 'datawarehouse-414323')
            client_email = credentials_info.get('client_email', '')
            
            logger.info(f"Usando credenciales de BigQuery:")
            logger.info(f"  - Project ID: {project_id}")
            logger.info(f"  - Client Email: {client_email}")
            
            # Verificar que estamos usando la SA correcta
            if client_email != "data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com":
                logger.warning(f"SA incorrecta: {client_email}. Se esperaba: data-engineering-viz@datawarehouse-414323.iam.gserviceaccount.com")
            
            # Guardar las credenciales en un archivo
            self.save_credentials_to_file(credentials_json)
            
            # Construir la URI de BigQuery usando el formato correcto
            uri = f"bigquery://{project_id}?credentials_path={self.CREDENTIALS_PATH}&location=us-central1"
            logger.info(f"URI construida: {uri}")
            return uri
        except Exception as e:
            logger.error(f"Error al construir URI de BigQuery: {str(e)}")
            raise Exception(f"Error al construir URI of BigQuery: {str(e)}")

    async def construct_mssql_uri(self, dest: MSSQLDestinationConfig) -> str:
        """
        Construye la URI de conexión para MSSQL utilizando Secret Manager.
        
        Args:
            dest: Configuración de destino de MSSQL
            
        Returns:
            str: URI de conexión formateada
        """
        try:
            # Obtener credenciales de Secret Manager
            mssql_credentials = self.get_secret(self.MSSQL_SECRET_ID)
            
            # Devolver directamente las credenciales para MSSQL
            logger.info(f"URI de MSSQL construida")
            return mssql_credentials
        except Exception as e:
            logger.error(f"Error al construir URI de MSSQL: {str(e)}")
            raise Exception(f"Error al construir URI de MSSQL: {str(e)}")
    
    async def process_dataset_replication(
        self, 
        dataset_id: str,
        schema_naming: str, 
        csv_file: Optional[str] = None,
        yes: bool = True
        ) -> Dict[str, Any]:
        """
        Procesa la replicación de un dataset completo de forma asíncrona.
        
        Args:
            dataset_id: Nombre del dataset en BigQuery
            schema_naming: Estrategia de nombrado de esquema 
            csv_file: Nombre del archivo CSV con la lista de tablas (opcional)
            yes: Confirmar automáticamente
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Obtener tablas del dataset de origen
            logger.info(f"Obteniendo tablas del dataset {dataset_id}")
            tablas = await self.obtain_datasets_tables(dataset_id, csv_file)
            
            if not tablas:
                return {
                    "status": "warning",
                    "details": f"No se encontraron tablas para replicar en el dataset {dataset_id}."
                }
            
            # Obtener las credenciales y construir URIs
            logger.info(f"Construyendo URIs de conexión")
            bigquery_credentials = self.get_secret(self.BIGQUERY_SECRET_ID)
            source_uri = await self.construct_bigquery_uri(bigquery_credentials)
            dest_uri = self.get_secret(self.MSSQL_SECRET_ID)
            
            # Ejecutar replicación de todas las tablas
            logger.info(f"Iniciando replicación de {len(tablas)} tablas")
            tablas_results = await self.run_dataset_replication(
                source_uri, 
                dest_uri, 
                tablas, 
                schema_naming,
                yes
            )
            
            # Devolver resultados
            return {
                "dataset_name": dataset_id,
                "status": "success",
                "tables_replicated": len(tablas),
                "tables_results": tablas_results
            }
            
        except Exception as e:
            logger.error(f"Error en la replicación del dataset {dataset_id}: {str(e)}")
            return {
                "status": "error",
                "details": f"Error en la replicación del dataset: {str(e)}"
            }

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
                # Transformar el nombre de la tabla para SQL Server
                sql_table_name = tabla
                
                # Eliminar el sufijo "_mapping" si existe
                if "_mapping" in sql_table_name:
                    sql_table_name = sql_table_name.split("_mapping")[0]
                
                # Eliminar el prefijo numérico si existe (formato: 108_MswCatAgente)
                if sql_table_name[0].isdigit() and "_" in sql_table_name:
                    sql_table_name = sql_table_name.split("_", 1)[1]
                
                logger.info(f"Replicando tabla: BQ={tabla} -> SQL=SAPSch.{sql_table_name}")
                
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
                    "--dest-table", f"SAPSch.{sql_table_name}",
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
                        "sql_table": f"SAPSch.{sql_table_name}",
                        "status": "success",
                        "details": stdout.decode() if stdout else None
                    })
                else:
                    results.append({
                        "table": tabla,
                        "sql_table": f"SAPSch.{sql_table_name}",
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