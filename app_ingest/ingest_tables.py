import asyncio
import logging
from typing import Dict, Any
from google.cloud import secretmanager
import json
import os
import tempfile

logger = logging.getLogger(__name__)

class IngestTables:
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

    def construct_bigquery_uri(self, credentials_json: str) -> str:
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

    async def replicate(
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
            # Obtener las URIs de los secretos
            bigquery_credentials = self.get_secret(self.BIGQUERY_SECRET_ID)
            source_uri = self.construct_bigquery_uri(bigquery_credentials)
            dest_uri = self.get_secret(self.MSSQL_SECRET_ID)

            # Construir el comando base
            cmd = [
                "ingestr", "ingest",
                "--yes",
                "--source-uri", source_uri,
                "--dest-uri", dest_uri,
                
            ]
            
            # Agregar la tabla de origen
            if source_table:
                # Si la tabla comienza con un número, usar backticks en la consulta SQL
                if source_table[0].isdigit():
                    cmd.extend(["--source-table", f"query:select * from `{source_table}`"])
                else:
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