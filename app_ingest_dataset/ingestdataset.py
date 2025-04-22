import pandas as pd
import io
import os
import asyncio
import logging
import subprocess
import time
import multiprocessing
import glob
from typing import List, Dict, Optional, Any, Tuple, Union
from fastapi import UploadFile, HTTPException, status
from app_ingest_dataset.ServerQueries import Queries
from app_ingest_dataset.MappingsColumn import MainColumn
from types import SimpleNamespace


class IngestDataset:
    """
    Servicio para replicación de datasets entre BigQuery (origen) y SQL Server (destino).
    """
    
    @staticmethod
    def construct_source_uri(source_config: Dict) -> str:
        """
        Construye el URI para la fuente BigQuery.
        
        Args:
            source_config: Configuración del origen
            
        Returns:
            str: URI formateado para BigQuery
        """
        credentials_path = source_config['credentials_path'].replace('\\', '/')
        project_id = source_config['ProjectId']
        source_uri = f"bigquery://{project_id}?credentials_path={credentials_path}"
        
        # Agregar location como un parámetro adicional si está presente
        if "location" in source_config:
            source_uri += f"&location={source_config['location']}"
            
        return source_uri
    
    @staticmethod
    def construct_destination_uri(destination_config: Dict) -> str:
        """
        Construye el URI para el destino SQL Server.
        
        Args:
            destination_config: Configuración del destino
            
        Returns:
            str: URI formateado para SQL Server
        """
        return f"mssql://{destination_config['User']}:{destination_config['Password']}@{destination_config['Server']}:{destination_config['Port']}/{destination_config['Database']}?driver=ODBC+Driver+17+for+SQL+Server&TrustServerCertificate=yes"
    
    @staticmethod
    def get_source_table(source_config: Dict) -> str:
        """
        Obtiene el nombre formateado de la tabla de origen (BigQuery).
        
        Args:
            source_config: Configuración del origen
            
        Returns:
            str: Nombre de tabla formateado
        """
        try:
            # Determinar el nombre de la tabla en formato dataset.table sin ProjectId
            if "Table" in source_config:
                # Limpiar el nombre de la tabla si tiene prefijo de esquema (como dbo_)
                table_name = source_config["Table"]
                if "_" in table_name and not "." in table_name:
                    parts = table_name.split('_', 1)
                    if len(parts) > 1 and parts[0].lower() in ["dbo", "temp", "staging", "stg"]:
                        # Si tiene un prefijo conocido de SQL Server, eliminarlo
                        clean_table_name = parts[1]
                        logging.info(f"Eliminando prefijo de esquema en origen: {table_name} -> {clean_table_name}")
                        table_name = clean_table_name
                
                # Si no tiene punto, añadir el dataset
                if "." not in table_name:
                    return f"{source_config['Dataset']}.{table_name}"
                else:
                    # Si ya tiene formato dataset.tabla, usarlo directamente
                    parts = table_name.split(".")
                    if len(parts) == 3 and parts[0] == source_config.get('ProjectId', ''):
                        # Si tiene formato project.dataset.table, extraer solo dataset.table
                        return f"{parts[1]}.{parts[2]}"
                    else:
                        return table_name
            return ""
        except Exception as e:
            logging.error(f"Error al obtener la tabla de origen: {str(e)}")
            return ""
    
    @staticmethod
    def get_destination_table(source_config_or_table_name: Union[Dict, str]) -> str:
        """
        Obtiene el nombre formateado de la tabla de destino (SQL Server).
        
        Args:
            source_config_or_table_name: Configuración del origen o directamente el nombre de la tabla
            
        Returns:
            str: Nombre de tabla formateado para SQL Server
        """
        try:
            # Determinar el nombre de la tabla
            if isinstance(source_config_or_table_name, dict):
                # Si es un diccionario, extraer el nombre de la tabla
                if "Table" in source_config_or_table_name:
                    table_name = source_config_or_table_name["Table"].split(".")[-1]
                else:
                    return ""
            else:
                # Si es directamente una cadena, usarla como nombre de tabla
                table_name = source_config_or_table_name.split(".")[-1]
            
            # Transformar para SQL Server: necesitamos formato esquema.tabla
            # Si el nombre tiene un guion bajo, usar la primera parte como esquema
            if "_" in table_name:
                parts = table_name.split("_", 1)  # Dividir solo en el primer guion bajo
                if len(parts) == 2:
                    schema = parts[0]
                    remaining = parts[1]
                    return f"{schema}.{remaining}"
                else:
                    # Si no se puede dividir correctamente, usar dbo como esquema predeterminado
                    return f"dbo.{table_name}"
            else:
                # Si no hay guion bajo, usar dbo como esquema predeterminado
                return f"dbo.{table_name}"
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
            # Configurar credenciales
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = config["Source"]["credentials_path"]
            
            # Configurar la ubicación de BigQuery si se proporciona
            if "location" in config["Source"]:
                os.environ["BIGQUERY_LOCATION"] = config["Source"]["location"]
            
            # Construir URIs usando las funciones dedicadas
            source_uri = IngestDataset.construct_source_uri(config["Source"])
            destination_uri = IngestDataset.construct_destination_uri(config["Destination"])
            
            # Obtener nombres de tablas formateados
            source_table = IngestDataset.get_source_table(config["Source"])
            
            # Verificar si la tabla existe en SQL Server
            destination_table = IngestDataset.get_destination_table(config["Source"])
            if destination_table:
                # Verificar si la tabla existe en SQL Server
                schema_name, table_name = destination_table.split('.')
                
                # Establecer conexión con SQL Server
                conexion = Queries(config["Destination"])
                cursor, conn = conexion.SQL_Query()
                
                if cursor and conn:
                    # Consulta para verificar si la tabla existe
                    check_query = f"""
                    SELECT COUNT(1) FROM INFORMATION_SCHEMA.TABLES 
                    WHERE TABLE_SCHEMA = '{schema_name}' AND TABLE_NAME = '{table_name}'
                    """
                    cursor.execute(check_query)
                    result = cursor.fetchone()[0]  # Obtenemos el conteo (0 o 1)
                    
                    # Cerrar la conexión antes de continuar
                    cursor.close()
                    conn.close()
                    
                    if result == 0:  # La tabla no existe
                        print(f"La tabla {destination_table} no existe. Creándola...")
                        # Crear la tabla usando MainColumn
                        destination_table = MainColumn(config)
                        
                        if destination_table is False:
                            logging.error("Error al crear la tabla de destino.")
                            return False, "Error al crear la tabla de destino."
                        print(f"Tabla creada: {destination_table}")
                else:
                    logging.warning("No se pudo establecer conexión con SQL Server para verificar si la tabla existe.")
            
            # Construir el comando base
            cmd = [
                "ingestr",
                "ingest",
                "--source-uri", source_uri,
                "--dest-uri", destination_uri,
            ]
            
            # Añadir nombres de tablas
            if source_table:
                cmd.extend(["--source-table", source_table])
                
            if destination_table:
                cmd.extend(["--dest-table", destination_table])
            
            # Agregar opciones adicionales
            if config.get("schema_naming"):
                cmd.extend(["--schema-naming", config["schema_naming"]])
                
            # Siempre modo no interactivo
            cmd.append("--yes")
            
            # Configurar el ambiente
            env = os.environ.copy()
            env['PYTHONUNBUFFERED'] = '1'
            env['INGESTR_NON_INTERACTIVE'] = '1'
            
            # Para depuración - imprimir variables clave
            logging.info(f"Ejecutando comando: {' '.join(cmd)}")
            print(f"Comando a ejecutar: {' '.join(cmd)}")
            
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
    def process_table(args) -> Dict[str, Any]:
        """
        Función auxiliar para procesar una tabla en un proceso separado.
        
        Args:
            args: Tupla (índice, tabla, configuración)
            
        Returns:
            Dict[str, Any]: Resultado de la replicación
        """
        i, table, config = args
        try:
            # Ejecutar la replicación
            success, log = IngestDataset.run_ingestr(config)
            
            # Determinar el nombre a mostrar
            if isinstance(table, dict) and "table_id" in table:
                display_name = table["table_id"]
            else:
                display_name = table if isinstance(table, str) else str(table)

            # Devolver el resultado
            return {
                "table_index": i,
                "table_name": display_name,
                "status": "success" if success else "error",
                "details": log
            }
        except Exception as e:
            # Manejar errores
            if isinstance(table, dict) and "table_id" in table:
                table_name = table["table_id"]
            else:
                table_name = table if isinstance(table, str) else str(table)
                
            return {
                "table_index": i,
                "table_name": table_name,
                "status": "error",
                "details": str(e)
            }
    
    @staticmethod
    async def run_dataset_replication(
        source_config: Dict,
        destination_config: Dict,
        tables: List,
        schema_naming: str = "direct",
        yes: bool = True,
        max_workers: int = 10
    ) -> List[Dict[str, Any]]:
        """
        Procesa la replicación de todas las tablas de un dataset de BigQuery a SQL Server.
        
        Args:
            source_config: Configuración del dataset de origen (BigQuery)
            destination_config: Configuración del dataset de destino (SQL Server)
            tables: Lista de tablas a replicar
            schema_naming: Estrategia de nombrado de esquemas
            yes: Confirmar automáticamente
            max_workers: Número máximo de trabajadores concurrentes

        Returns:
            List[Dict[str, Any]]: Resultados de cada replicación
        """
        results = []
        
        try:
            # Preparar las configuraciones para cada tabla
            table_configs = []
            
            for i, table in enumerate(tables):
                try:
                    # Crear una copia de las configuraciones
                    table_source_config = source_config.copy()
                    table_dest_config = destination_config.copy()
                    
                    # Configurar la tabla actual
                    if isinstance(table, dict) and "table_id" in table:
                        # Formato con información del ID de tabla
                        table_id = table["table_id"]
                        table_source_config["Table"] = f"{source_config['Dataset']}.{table_id}"
                        
                        # Usar la función dedicada directamente con el nombre de tabla
                        table_dest_config["Table"] = IngestDataset.get_destination_table(table_id)
                    else:
                        # Formato simple (string)
                        table_name = table
                        if "." not in table_name:
                            table_source_config["Table"] = f"{source_config['Dataset']}.{table_name}"
                        else:
                            table_source_config["Table"] = table_name
                        
                        # Usar la función dedicada directamente con el nombre de tabla
                        table_dest_config["Table"] = IngestDataset.get_destination_table(table_name)
                    
                    # Configurar la replicación para esta tabla
                    config = {
                        "Source": table_source_config,
                        "Destination": table_dest_config,
                        "schema_naming": schema_naming,
                        "yes": yes
                    }
                    
                    # Agregar a la lista de configuraciones
                    table_configs.append((i, table, config))
                    
                except Exception as e:
                    # Capturar errores específicos por tabla
                    table_name = table["table_id"] if isinstance(table, dict) and "table_id" in table else str(table)
                    results.append({
                        "table_index": i,
                        "table_name": table_name,
                        "status": "error",
                        "details": f"Error preparando configuración: {str(e)}"
                    })
            
            # Usar multiprocesamiento para ejecutar la replicación de todas las tablas en paralelo
            if table_configs:
                # Determinar el número de procesos a utilizar
                processes = min(max_workers, len(table_configs))
                
                # Ejecutar mediante thread pool para mantener el bucle de eventos
                with multiprocessing.Pool(processes=processes) as pool:
                    # Mapear cada configuración a la función process_table
                    parallel_results = await asyncio.to_thread(
                        pool.map, 
                        IngestDataset.process_table, 
                        table_configs
                    )
                    
                    # Agregar los resultados
                    results.extend(parallel_results)
            
            return results
            
        except Exception as e:
            # Capturar errores generales
            logging.error(f"Error en la replicación de dataset: {str(e)}")
            return [{
                "status": "error",
                "details": f"Error general: {str(e)}"
            }]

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
            required_fields = {
                "Source": ["type", "ProjectId", "Dataset", "Table", "credentials_path"],
                "Destination": ["type", "Server", "User", "Password", "Port", "Database"]
            }
            
            for section, fields in required_fields.items():
                for field in fields:
                    if field not in replication_config[section]:
                        return False, f"Error: Campo {field} no encontrado en {section}"
            
            # Buscar el archivo de credenciales
            if "credentials_path" in replication_config["Source"]:
                # Ya no usamos find_credentials_file
                credentials_path = replication_config["Source"]["credentials_path"]
                if credentials_path:
                    replication_config["Source"]["credentials_path"] = credentials_path
            
            # Ejecutar run_ingestr en un thread pool para evitar bloquear el bucle de eventos
            return await asyncio.to_thread(IngestDataset.run_ingestr, replication_config)
        except Exception as e:
            logging.error(f"Error en process_replication: {str(e)}")
            return False, f"Error en replicación: {str(e)}"
