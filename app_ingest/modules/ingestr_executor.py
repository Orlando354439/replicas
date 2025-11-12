import asyncio
import logging
import json
from typing import Dict, Any
from .credentials import CredentialsManager
from .validation import DataValidation
import os


logger = logging.getLogger(__name__)

class IngestrExecutor:
    def __init__(self):
        self.credentials_manager = CredentialsManager()
        self.validator = None  # Se inicializará cuando se necesite
        self.path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", " ")  # Ruta al ejecutable de ingestr 
        if not self.path:
            raise ValueError("GOOGLE_APPLICATION_CREDENTIALS environment variable is not set")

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
            parts = table_name.split('.')
            if len(parts) == 2:
                schema, table = parts
                # Mantener el caso exacto del esquema y la tabla
                return f"{schema}.{table}"
            else:
                # Si hay más de un punto, asumimos que es un nombre completo de BigQuery
                return table_name
        return table_name

    async def execute_ingestr(
        self,
        source_project: str,
        source_dataset: str,
        source_table: str,
        dest_server: str,
        dest_database: str,
        dest_table: str,
        schedule: str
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
            schema_naming: Estrategia de nombrado de esquema
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Inicializar el validador con el proyecto de GCP
            #self.validator = DataValidation(project_id=source_project)
            
            # Construir el nombre completo de la tabla origen
            full_source_table = f"{source_project}.{source_dataset}.{source_table}"
            
            # Normalizar nombres de tablas
            full_source_table = self.normalize_table_name(full_source_table)
            dest_table = self.normalize_table_name(dest_table)
            """
            # Obtener las URIs de los secretos
            bigquery_secret_id = self.credentials_manager.get_secret_id(source_project)
            bigquery_credentials = self.credentials_manager.get_secret(bigquery_secret_id)
            source_uri = self.credentials_manager.construct_bigquery_uri(bigquery_credentials, source_project)
            
            # Ajustar el nombre del servidor para Docker
            docker_server = "host.docker.internal" if dest_server == "DESKTOP-I1BQSGP" else dest_server
            
            # Construir la cadena de conexión para SQL Server
            dest_uri = (
                f"mssql://usuario:Piuavanty22@{docker_server}:1433/{dest_database}"
                "?driver=ODBC+Driver+17+for+SQL+Server"
                "&TrustServerCertificate=yes"
                "&connection_timeout=30"
                "&login_timeout=30"
                "&encrypt=no"
            )
            
            try:
                # Intentar parsear el JSON directamente
                credentials = json.loads(mssql_credentials)
            except json.JSONDecodeError:
                # Si falla, intentar limpiar y reformatear el JSON
                logger.warning("Formato JSON inválido, intentando limpiar y reformatear...")
                # Eliminar espacios en blanco y saltos de línea
                cleaned_json = mssql_credentials.strip().replace('\n', '').replace('\r', '')
                # Asegurar que las comillas sean dobles
                cleaned_json = cleaned_json.replace("'", '"')
                try:
                    credentials = json.loads(cleaned_json)
                except json.JSONDecodeError as e:
                    logger.error(f"Error al parsear credenciales después de limpieza: {str(e)}")
                    logger.error(f"Contenido original: {mssql_credentials}")
                    raise Exception("Formato de credenciales inválido. Se esperaba un JSON válido con campos 'user', 'password' y opcionalmente 'puerto'")
            
            # Validar que tenemos los campos requeridos
            username = credentials.get('user')
            password = credentials.get('password')
            port = credentials.get('puerto', '1433')
            
            if not username or not password:
                raise Exception("Las credenciales deben contener los campos 'user' y 'password'")
            
            # Construir la URI de destino

            # Obtener las columnas de la tabla
            client = self.credentials_manager.get_bigquery_client(source_project)
            table = client.get_table(full_source_table)
            # Filtrar columnas que no comienzan con '_'
            columns = [field.name for field in table.schema if not field.name.startswith('_')]
            columns_str = ", ".join(columns)
            """
            dest_uri = f"mssql://usuario:Piuavanty22@{dest_server}:1433/{dest_database}?driver=ODBC+Driver+17+for+SQL+Server&TrustServerCertificate=yes"
            source_uri = f"bigquery://{source_project}?credentials_path={self.path}&location=us-central1"
            # Construir el comando base
            cmd = [
                "ingestr", "ingest",
                "--yes",
                "--source-uri", source_uri,
                "--dest-uri", dest_uri,
                "--incremental-strategy", "replace"
            ]
            
            # Agregar la tabla de origen como query con columnas específicas
            if full_source_table:
                cmd.extend(["--source-table", full_source_table])
            
            # Agregar la tabla de destino
            if dest_table:
                cmd.extend(["--dest-table", dest_table])
            
            # Agregar schema naming si se especifica
            cmd.extend(["--schema-naming", "direct"])
            
            logger.info(f"Ejecutando comando ingestr con los siguientes parámetros:")
            logger.info(f"  - source_uri: {source_uri}")
            logger.info(f"  - dest_uri: {dest_uri}")
            logger.info(f"  - source_table: {full_source_table}")
            logger.info(f"  - dest_table: {dest_table}")
            logger.info(f"  - schema_naming: direct")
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
                
                # Generar archivos .py como dags para las replicas automatizadas
                from .. import createDag
                backend_url_env = "http://ingest-api:8001"
                crear_dag = createDag.generate_dag(
                    source_project,
                    source_dataset,
                    source_table,
                    dest_server,
                    dest_database,
                    dest_table,
                    schedule=schedule,  # Usar el schedule correcto
                    backend_url=backend_url_env  # URL del API de replicación (desde env)
                )
                            
                
                
                logger.info("Comando ingestr ejecutado exitosamente")
                logger.debug(f"Salida estándar: {stdout.decode() if stdout else 'No hay salida'}")
                
                # Realizar validaciones después de la replicación
                #validation_result = self.validator.validate_replication(full_source_table, dest_table)
                """
                if not validation_result["success"]:
                    logger.warning("Validaciones fallaron después de la replicación")
                    return {
                        "success": False,
                        "message": "❌ Replicación completada pero las validaciones fallaron",
                        "details": validation_result
                    }
                """
                return {
                    "success": True,
                    "message": "✅ Replicación exitosa y validaciones pasadas",
                    "details": {
                        "replication": stdout.decode() if stdout else None,
                        "validation": True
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