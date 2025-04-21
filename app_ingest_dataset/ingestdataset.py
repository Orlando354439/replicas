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


class IngestDataset:
    """
    Servicio para replicación de datasets entre diferentes bases de datos.
    """
    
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
            
            # Construir URIs
            source_uri = ""
            source_type = config["Source"].get("type")
            if source_type == "bigquery":
                credentials_path = config["Source"]["credentials_path"].replace('\\', '/')
                # Asegurar que ProjectId está correctamente aislado en la URI
                project_id = config['Source']['ProjectId']
                source_uri = f"bigquery://{project_id}?credentials_path={credentials_path}"
                
                # Agregar location como un parámetro adicional si está presente
                if "location" in config["Source"]:
                    source_uri += f"&location={config['Source']['location']}"
            else:
                raise ValueError(f"Tipo de origen no soportado: {source_type}")
            
            destination_uri = ""
            dest_type = config["Destination"].get("type")
            if dest_type == "mssql":
                destination_uri = f"mssql://{config['Destination']['User']}:{config['Destination']['Password']}@{config['Destination']['Server']}:{config['Destination']['Port']}/{config['Destination']['Database']}?driver=ODBC+Driver+17+for+SQL+Server&TrustServerCertificate=yes"
            else:
                raise ValueError(f"Tipo de destino no soportado: {dest_type}")
            
            # Obtener nombres de tablas - Enfoque simple que separa completamente ProjectId
            source_table = ""
            if source_type == "bigquery" and "Table" in config["Source"]:
                # Determinar el nombre de la tabla en formato dataset.table sin ProjectId
                if "." not in config["Source"]["Table"]:
                    # Si no tiene punto, añadir solo el dataset
                    source_table = f"{config['Source']['Dataset']}.{config['Source']['Table']}"
                else:
                    # Si ya tiene formato dataset.tabla, usarlo directamente
                    # (pero asegurarse de no incluir ProjectId si ya estuviera incluido)
                    parts = config["Source"]["Table"].split(".")
                    if len(parts) == 3 and parts[0] == config['Source']['ProjectId']:
                        # Si ya tiene project.dataset.table, extraer solo dataset.table
                        source_table = f"{parts[1]}.{parts[2]}"
                    elif len(parts) == 2:
                        # Si tiene formato dataset.table, usarlo como está
                        source_table = config["Source"]["Table"]
                    else:
                        # Para otros formatos, usar como está
                        source_table = config["Source"]["Table"]
            
            # Transformar el nombre de la tabla para el destino 
            destination_table = ""
            if "Table" in config["Source"]:
                # Para tablas de BigQuery, obtener solo el nombre de la tabla sin el dataset
                if source_type == "bigquery":
                    table_name = ""
                    if "." in config["Source"]["Table"]:
                        # Si tiene formato dataset.tabla o project.dataset.tabla, extraer solo la parte de la tabla
                        table_name = config["Source"]["Table"].split(".")[-1]
                    else:
                        # Si es solo el nombre de la tabla, usarlo directamente
                        table_name = config["Source"]["Table"]
                    
                    # Transformar el nombre para SQL Server: convertir el primer guion bajo a punto
                    # Por ejemplo: "PalSch_PalTraProduccion" -> "PalSch.PalTraProduccion"
                    if "_" in table_name:
                        parts = table_name.split("_", 1)  # Dividir solo en el primer guion bajo
                        if len(parts) == 2:
                            schema = parts[0]
                            remaining = parts[1]
                            destination_table = f"{schema}.{remaining}"
                    else:
                        # Si no hay guion bajo, usar el nombre tal cual
                        destination_table = table_name
                else:
                    # Para otros tipos de origen, usar el nombre como está
                    destination_table = config["Source"]["Table"]
            
            # Construir el comando base
            cmd = [
                "ingestr",
                "ingest",
                "--source-uri", source_uri,
                "--dest-uri", destination_uri,
            ]
            
            # Añadir nombres de tablas si son necesarios
            if source_table:
                # En lugar de --source-table, usar --source-query con una consulta SELECT
                # Esto evita que ingestr intente construir el ID completo de la tabla
                query = f"SELECT * FROM `{source_table}`"
                cmd.extend(["--source-query", query])
                
            if destination_table:
                cmd.extend(["--dest-table", destination_table])
            
            # Agregar opciones adicionales si están presentes
            if config.get("schema_naming"):
                cmd.extend(["--schema-naming", config["schema_naming"]])
                
            if config.get("yes", True):
                cmd.append("--yes")  # Modo no interactivo
            
            # Configurar el ambiente para modo no interactivo
            env = os.environ.copy()
            env['PYTHONUNBUFFERED'] = '1'
            env['INGESTR_NON_INTERACTIVE'] = '1'
            
            # Para depuración - imprimir variables clave
            print("\n--- Valores de depuración ---")
            print(f"Source URI: {source_uri}")
            print(f"Consulta SQL: SELECT * FROM `{source_table}`")
            print(f"Destination Table: {destination_table}")
            print("----------------------------\n")
            
            # Ejecutar el comando
            try:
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
                    
                    # Verificar si es un error específico de formato de tabla
                    if "table_id must be a fully-qualified ID in standard SQL format" in error_msg:
                        logging.error("Error de formato de tabla detectado. Intentando solución alternativa...")
                        # Aquí podríamos implementar una solución alternativa en el futuro
                    
                    return False, f"Error en la ejecución: {error_msg}"
            except Exception as e:
                logging.error(f"Error ejecutando comando: {str(e)}")
                return False, str(e)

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
            
            # Determinar el nombre a mostrar según el tipo de tabla
            if isinstance(table, dict):
                if "table_id" in table:
                    # Nuevo formato con información del esquema
                    table_name = table["table_id"]
                    schema_name = table.get("schema", "default")
                    display_name = f"{schema_name}.{table.get('table', table_name)}"
                else:
                    # Formato MSSQL existente
                    table_name = table["table"]
                    schema_name = table["schema"]
                    display_name = f"{schema_name}.{table_name}"
            else:
                # Formato simple (cadena)
                table_name = table.split(".")[-1] if "." in table else table
                display_name = table

            # Devolver el resultado
            return {
                "table_index": i,
                "table_name": display_name,
                "status": "success" if success else "error",
                "details": log
            }
        except Exception as e:
            # Determinar el nombre a mostrar para el error
            if isinstance(table, dict):
                if "table_id" in table:
                    table_name = f"{table.get('schema', 'default')}.{table.get('table', table['table_id'])}"
                else:
                    table_name = f"{table['schema']}.{table['table']}"
            else:
                table_name = table.split(".")[-1] if "." in table else table
                
            # Manejar errores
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
        Procesa la replicación de todas las tablas de un dataset de origen a un dataset de destino.
        
        Args:
            source_config: Configuración del dataset de origen
            destination_config: Configuración del dataset de destino
            tables: Lista de tablas a replicar (formato según el origen)
            schema_naming: Estrategia de nombrado de esquemas
            yes: Confirmar automáticamente
            max_workers: Número máximo de trabajadores concurrentes

        Returns:
            List[Dict[str, Any]]: Resultados de cada replicación
        """
        results = []
        
        try:
            # Procesar cada tabla según el tipo de origen
            source_type = source_config.get("type")
            dest_type = destination_config.get("type")
            
            # Preparar las configuraciones para cada tabla
            table_configs = []
            
            for i, table in enumerate(tables):
                try:
                    # Crear una copia de las configuraciones
                    table_source_config = source_config.copy()
                    table_dest_config = destination_config.copy()
                    
                    # Configurar la tabla actual según el origen
                    if source_type == "bigquery":
                        # Para BigQuery, verificamos el formato de la tabla
                        if isinstance(table, dict):
                            # Nuevo formato con información del esquema
                            table_id = table["table_id"]
                            
                            # Configurar la tabla de origen con el formato dataset.tabla
                            table_source_config["Table"] = f"{source_config['Dataset']}.{table_id}"
                            
                            # Para el destino, usar el formato adecuado según el tipo
                            if dest_type == "bigquery":
                                table_dest_config["Table"] = f"{destination_config['Dataset']}.{table_id}"
                            elif dest_type == "mssql":
                                # Si la tabla tiene esquema detectado, usarlo
                                if "schema" in table and table["schema"] != "default":
                                    table_dest_config["Table"] = f"{table['schema']}.{table['table']}"
                                else:
                                    table_dest_config["Table"] = table_id
                            else:
                                table_dest_config["Table"] = table_id
                        else:
                            # Formato antiguo (cadena simple)
                            # Para BigQuery, necesitamos asegurar que la tabla tenga el formato <dataset>.<table>
                            if "." in table:
                                # Si ya tiene formato dataset.tabla, usarla directamente
                                table_source_config["Table"] = table
                            else:
                                # Si es solo el nombre de la tabla, agregar el dataset
                                table_source_config["Table"] = f"{source_config['Dataset']}.{table}"
                            
                            # Para el destino, si también es BigQuery, usar el formato correcto
                            if dest_type == "bigquery":
                                if "." in table:
                                    # Si la tabla origen ya tiene formato dataset.tabla, extraer solo la tabla
                                    parts = table.split(".")
                                    table_dest_config["Table"] = f"{destination_config['Dataset']}.{parts[-1]}"
                                else:
                                    table_dest_config["Table"] = f"{destination_config['Dataset']}.{table}"
                            else:
                                # Transformar el nombre para SQL Server
                                table_name = table.split(".")[-1] if "." in table else table
                                
                                # Transformar formato: "PalSch_PalTraProduccion" -> "PalSch.PalTraProduccion"
                                if "_" in table_name:
                                    parts = table_name.split("_", 1)  # Dividir solo en el primer guion bajo
                                    if len(parts) == 2:
                                        schema = parts[0]
                                        remaining = parts[1]
                                        table_dest_config["Table"] = f"{schema}.{remaining}"
                                else:
                                    # Si no hay guion bajo, usar el nombre tal cual
                                    table_dest_config["Table"] = table_name
                    elif source_type == "mssql":
                        # En MSSQL, tabla contiene schema y nombre de tabla
                        table_source_config["Table"] = f"{table['schema']}.{table['table']}"
                        
                        # Configurar el destino según su tipo
                        if dest_type == "bigquery":
                            # Para BigQuery, usamos un prefijo con guión bajo
                            table_dest_config["Table"] = f"{table['schema']}_{table['table']}"
                        elif dest_type == "mssql":
                            # Para MSSQL como destino, usar también el esquema con punto
                            table_dest_config["Table"] = f"{table['schema']}.{table['table']}"
                        else:
                            # Para otros destinos, solo el nombre de la tabla
                            table_dest_config["Table"] = table['table']
                    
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
                    results.append({
                        "table_index": i,
                        "table_name": table['table'] if isinstance(table, dict) else (table.split(".")[-1] if "." in table else table),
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
            for field in ["type", "Table"]:
                if field not in replication_config["Source"]:
                    return False, f"Error: Campo {field} no encontrado en Source"
                    
                if field not in replication_config["Destination"]:
                    return False, f"Error: Campo {field} no encontrado en Destination"
            
            # Buscar el archivo de credenciales
            if "credentials_path" in replication_config["Source"]:
                # Buscar en ubicaciones alternativas si la ruta original no existe
                credentials_path = IngestDataset.find_credentials_file(replication_config["Source"]["credentials_path"])
                if credentials_path:
                    replication_config["Source"]["credentials_path"] = credentials_path
            
            # Ejecutar run_ingestr en un thread pool para evitar bloquear el bucle de eventos
            return await asyncio.to_thread(IngestDataset.run_ingestr,  replication_config)
        except Exception as e:
            raise Exception(f"Error en replicación: {str(e)}")

    @staticmethod
    async def obtain_datasets_tables(source_config: Dict) -> List:
        """
        Obtiene la lista de tablas en el dataset de origen especificado.
        
        Args:
            source_config: Configuración del origen
            
        Returns:
            List: Lista de tablas encontradas
            
        Raises:
            HTTPException: Si ocurre un error durante la obtención de tablas
        """
        try:
            source_type = source_config.get("type", "").lower()
                
            # Normalizar los datos según el tipo de origen
            if source_type == "bigquery":
                datos_normalizados = {
                    'type': source_config["type"],
                    'ProjectId': source_config["ProjectId"],
                    'Dataset': source_config["Dataset"],
                    'credentials_path': source_config["credentials_path"],
                    'location': source_config.get("location", "us-central1")
                }
                # Usar la clase correcta Autenticador_Credencial en lugar de Autenticador
                from app_ingest_dataset.Datasets.ObtainTables import Autenticador_Credencial
                autenticador = Autenticador_Credencial(datos_normalizados)
                tablas = autenticador.BQ_Autenticador()
                return tablas

            else:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Origen '{source_type}' no soportado para obtener tablas"
                )
        except Exception as e:
            if isinstance(e, HTTPException):
                raise e
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error al obtener tablas del dataset: {str(e)}"
            )

    @staticmethod
    def find_credentials_file(original_path: str) -> str:
        """
        Busca el archivo de credenciales en ubicaciones alternativas si no existe en la ruta original.
        
        Args:
            original_path: Ruta original del archivo de credenciales
            
        Returns:
            str: Ruta válida del archivo de credenciales, o la original si no se encuentra
        """
        if os.path.exists(original_path):
            return original_path
            
        # Intentar buscar en rutas relativas
        base_name = os.path.basename(original_path)
        possible_paths = [
            f"./{base_name}",
            f"./credentials/{base_name}",
            f"../credentials/{base_name}",
        ]
        
        # Buscar en el directorio actual y sus subdirectorios
        for root, dirs, files in os.walk(".", topdown=True, followlinks=False):
            if base_name in files:
                found_path = os.path.join(root, base_name)
                logging.info(f"Encontrado archivo de credenciales en: {found_path}")
                return found_path
                
        # Si no se encuentra, intentar las rutas específicas
        for path in possible_paths:
            if os.path.exists(path):
                logging.info(f"Encontrado archivo de credenciales en: {path}")
                return path
                
        # Si no se encuentra en ninguna parte, devolver la ruta original
        logging.warning(f"No se encontró el archivo de credenciales: {original_path}")
        return original_path

