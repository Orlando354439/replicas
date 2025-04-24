import pandas as pd
import io
import os
import asyncio
import logging
import subprocess
import time
import multiprocessing
import glob
from typing import List, Dict, Optional, Any, Tuple
from fastapi import UploadFile, HTTPException, status
from app_ingest_tables.Server_Queries import Queries
from app_ingest_tables.MappingsColumn import MainColumn
from google.cloud import secretmanager
import json

logger = logging.getLogger("ingest_service")

class IngestService:
    """
    Servicio para replicación de datos entre diferentes bases de datos.
    """
    
    @staticmethod
    def get_secret(secret_id: str) -> str:
        """
        Obtiene un secreto de Secret Manager.
        
        Args:
            secret_id: ID del secreto en formato 'projects/{project_id}/secrets/{secret_id}/versions/{version}'
            
        Returns:
            str: Contenido del secreto
        """
        try:
            client = secretmanager.SecretManagerServiceClient()
            response = client.access_secret_version(request={"name": secret_id})
            return response.payload.data.decode("UTF-8")
        except Exception as e:
            logger.error(f"Error al obtener el secreto: {str(e)}")
            return None

    @staticmethod
    def construct_source_uri(source_config: Dict) -> str:
        source_type = source_config.get("type")
        
        if source_type == "bigquery":
            # Obtener las credenciales de Secret Manager
            credentials_json = IngestService.get_secret(source_config['credentials_path'])
            if not credentials_json:
                raise ValueError("No se pudieron obtener las credenciales de Secret Manager")
            
            # Crear credenciales desde el JSON
            credentials_info = json.loads(credentials_json)
            credentials = service_account.Credentials.from_service_account_info(credentials_info)
            
            # Construir el URI
            return f"bigquery://{source_config['ProjectId']}?credentials_info={json.dumps(credentials_info)}&location={source_config['location']}"
        else:
            raise ValueError(f"Tipo de origen no soportado: {source_type}")

    @staticmethod
    def construct_destination_uri(destination_config: Dict) -> str:
        dest_type = destination_config.get("type")
        
        if dest_type == "mssql":
            # Obtener la contraseña de Secret Manager si está en formato de secreto
            password = destination_config['Password']
            if password.startswith('projects/'):
                password = IngestService.get_secret(password)
                if not password:
                    raise ValueError("No se pudo obtener la contraseña de Secret Manager")
            
            # Formato estándar de mssql para ingestr con parámetros adicionales de seguridad
            return f"mssql://{destination_config['User']}:{password}@{destination_config['Server']}:{destination_config['Port']}/{destination_config['Database']}?driver=ODBC+Driver+17+for+SQL+Server&TrustServerCertificate=yes"
        else:
            raise ValueError(f"Tipo de destino no soportado: {dest_type}")

    @staticmethod
    def get_source_table(source_config: Dict) -> str:
        try:
            source_type = source_config.get("type")

            if source_type == "bigquery":
            # Verificar si la tabla ya incluye el nombre del dataset
                if "." not in source_config["Table"]:
                    return f"{source_config['Dataset']}.{source_config['Table']}"
        except Exception as e:
            logging.error(f"Error al obtener la tabla de origen: {str(e)}")
            return ""

    @staticmethod
    def get_destination_table(destination_config: Dict) -> str:
        """
        Devuelve el nombre de la tabla de destino basado en el tipo de base de datos
        
        Args:
            destination_config: Configuración de destino
            
        Returns:
            str: Nombre de la tabla formateado
        """
        try:
            extract_schema = destination_config["Table"].split("_")

            eliminate_schema = extract_schema.pop(0)

            join_schema = "_".join(extract_schema)

  
            return f"{eliminate_schema}.{join_schema}"
        except Exception as e:
            logging.error(f"Error al obtener la tabla de destino: {str(e)}")
            return ""

    @staticmethod
    def run_ingestr(config: Dict) -> Tuple[bool, str]:
        """
        Ejecuta la replicación usando ingestr CLI
        
        Args:
            config: Configuración de replicación
            
        Returns:
            Tuple[bool, str]: (Éxito, Log)
        """
        logging.info(f"Configuración de ingestión: {config}")
        
        try:
            # Obtener las credenciales de Secret Manager
            credentials_json = IngestService.get_secret(config["Source"]["credentials_path"])
            if not credentials_json:
                return False, "No se pudieron obtener las credenciales de Secret Manager"
            
            # Crear credenciales desde el JSON
            credentials_info = json.loads(credentials_json)
            
            # Configurar variables de entorno
            os.environ["GOOGLE_APPLICATION_CREDENTIALS_JSON"] = credentials_json
            
            # Configurar la ubicación de BigQuery si se proporciona
            if "location" in config["Source"]:
                os.environ["BIGQUERY_LOCATION"] = config["Source"]["location"]
            
            source_uri = IngestService.construct_source_uri(config["Source"])
            destination_uri = IngestService.construct_destination_uri(config["Destination"])

            source_table = IngestService.get_source_table(config["Source"])

            conexion = Queries(config["Destination"])
            cursor, conn = conexion.SQL_Query()
            destination_table = IngestService.get_destination_table(config["Source"])
            
            # Consulta para verificar si la tabla existe
            schema_name, table_name = destination_table.split('.')
            check_query = f"""
            SELECT COUNT(1) FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_SCHEMA = '{schema_name}' AND TABLE_NAME = '{table_name}'
            """
            cursor.execute(check_query)
            result = cursor.fetchone()[0]
            
            if result == 0:
                cursor.close()
                conn.close()
                destination_table = MainColumn(config)
            
            # Construir el comando
            cmd = [
                "ingestr",
                "ingest",
                "--source-uri", source_uri,
                "--dest-uri", destination_uri,
                "--source-table", source_table,
                "--dest-table", destination_table,
                "--yes"
            ]
            
            # Configurar el ambiente
            env = os.environ.copy()
            env['PYTHONUNBUFFERED'] = '1'
            env['INGESTR_NON_INTERACTIVE'] = '1'
            
            logging.info(f"Ejecutando comando: {' '.join(cmd)}")
            
            # Ejecutar el comando
            result = subprocess.run(
                cmd, 
                capture_output=True, 
                text=True,
                env=env
            )
            
            if result.returncode == 0:
                logging.info(f"Replicación exitosa: {result.stdout}")
                return True, result.stdout
            else:
                error_msg = result.stderr if result.stderr else "Error desconocido"
                logging.error(f"Error en la replicación: {error_msg}")
                return False, f"Error en la ejecución: {error_msg}"

        except Exception as e:
            logging.error(f"Error ejecutando ingestr: {str(e)}")
            return False, str(e)
    
    @staticmethod
    async def process_replication(config: Dict) -> Tuple[bool, str]:
        """
        Procesa una única replicación de forma asíncrona.
        
        Args:
            config: Configuración de replicación
            
        Returns:
            Tuple[bool, str]: (Éxito, Log)
        """
        try:
            logging.info(f"Iniciando replicación con configuración: {config}")
            
            # Si la configuración tiene 'replications', extraer la primera
            if "replications" in config and isinstance(config["replications"], list) and len(config["replications"]) > 0:
                logging.info("Detectada lista de replicaciones, usando la primera")
                replication_config = config["replications"][0]
            else:
                replication_config = config
                
            # Comprobar que tengamos Source y Destination
            if "Source" not in replication_config:
                return False, "Error: Configuración de Source no encontrada"
                
            if "Destination" not in replication_config:
                
                return False, "Error: Configuración de Destination no encontrada"
                
            # Asegurarse de que tenemos los campos necesarios
            for field in ["type", "Table"]:
                if field not in replication_config["Source"]:
                    return False, f"Error: Campo {field} no encontrado en Source"
            
            # Ejecutar run_ingestr en un thread pool para evitar bloquear el bucle de eventos
            return await asyncio.to_thread(IngestService.run_ingestr,  replication_config)
        except Exception as e:
            raise Exception(f"Error en replicación: {str(e)}")
