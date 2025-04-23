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
            # Verificar que tengamos la información mínima necesaria
            if "Table" not in source_config:
                print("ERROR: No se encontró 'Table' en la configuración de origen")
                return ""
            
            # Determinar el nombre de la tabla en formato dataset.table sin ProjectId
            table_name = source_config["Table"]
            print(f"Procesando tabla de origen: {table_name}")
            
            # Limpiar el nombre de la tabla si tiene prefijo de esquema (como dbo_)
            if "_" in table_name and not "." in table_name:
                parts = table_name.split('_', 1)
                if len(parts) > 1 and parts[0].lower() in ["dbo", "temp", "staging", "stg"]:
                    # Si tiene un prefijo conocido de SQL Server, eliminarlo
                    clean_table_name = parts[1]
                    logging.info(f"Eliminando prefijo de esquema en origen: {table_name} -> {clean_table_name}")
                    table_name = clean_table_name
                    print(f"Tabla origen limpia: {table_name}")
            
            # Formato final de la tabla
            result_table = table_name
            
            # Si no tiene punto, añadir el dataset
            if "." not in result_table and "Dataset" in source_config:
                result_table = f"{source_config['Dataset']}.{result_table}"
                print(f"Añadiendo dataset a la tabla: {result_table}")
            elif "." in result_table:
                # Si ya tiene formato dataset.tabla, verificar si incluye el proyecto
                parts = result_table.split(".")
                if len(parts) == 3 and parts[0] == source_config.get('ProjectId', ''):
                    # Si tiene formato project.dataset.table, extraer solo dataset.table
                    result_table = f"{parts[1]}.{parts[2]}"
                    print(f"Extrayendo dataset.table de project.dataset.table: {result_table}")
            
            print(f"Tabla de origen final: {result_table}")
            return result_table
        except Exception as e:
            logging.error(f"Error al obtener la tabla de origen: {str(e)}")
            print(f"ERROR en get_source_table: {str(e)}")
            
            # Intento de recuperación en caso de error
            if "Table" in source_config and "Dataset" in source_config:
                fallback = f"{source_config['Dataset']}.{source_config['Table']}"
                print(f"Usando valor de recuperación: {fallback}")
                return fallback
            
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
                    # Extraer solo el nombre puro de la tabla sin dataset
                    if "." in source_config_or_table_name["Table"]:
                        table_name = source_config_or_table_name["Table"].split(".")[-1]
                    else:
                        table_name = source_config_or_table_name["Table"]
                        
                    print(f"Nombre puro de tabla extraído: {table_name}")
                else:
                    print("ERROR: No se encontró clave 'Table' en la configuración")
                    return ""
            else:
                # Si es directamente una cadena, extraer solo el nombre de la tabla sin dataset
                if "." in source_config_or_table_name:
                    table_name = source_config_or_table_name.split(".")[-1]
                else:
                    table_name = source_config_or_table_name
                    
                print(f"Nombre puro de tabla extraído de string: {table_name}")
            
            # Verificar si tiene prefijo de dataset o esquema que debe eliminarse
            if "_" in table_name:
                parts = table_name.split("_", 1)
                
                # Si empieza con dbo_ convertir a formato dbo.
                if parts[0].lower() == "dbo":
                    result = f"dbo.{parts[1]}"
                    print(f"Convertido dbo_ a dbo.: {result}")
                    return result
                
                # Si el prefijo no es dbo, usar dbo como esquema
                print(f"Usando dbo como esquema para tabla: {parts[1]}")
                return f"dbo.{parts[1]}"
            else:
                # Si no hay guion bajo, usar dbo como esquema predeterminado
                print(f"No hay prefijo, usando dbo como esquema: dbo.{table_name}")
                return f"dbo.{table_name}"
        except Exception as e:
            logging.error(f"Error al obtener la tabla de destino: {str(e)}")
            print(f"ERROR en get_destination_table: {str(e)}")
            return "dbo.default_table"  # Valor predeterminado seguro en caso de error
    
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
        print(f"Configuración Source: {config['Source']}")
        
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
            print(f"Tabla de origen (source_table): {source_table}")
            
            # GARANTIZAR que source_table nunca sea vacío
            if not source_table and "Table" in config["Source"]:
                print(f"Warning: source_table está vacío, intentando usar directamente de config: {config['Source']['Table']}")
                source_table = config["Source"]["Table"]
                # Si aún no tiene el dataset incluido, agregarlo
                if "." not in source_table and "Dataset" in config["Source"]:
                    source_table = f"{config['Source']['Dataset']}.{source_table}"
                    print(f"Tabla origen corregida: {source_table}")
            
            # Obtener nombre de la tabla destino - importante usar el nombre puro y no pasar por get_destination_table
            # Extraer el nombre puro de la tabla (sin dataset)
            if "Table" in config["Source"]:
                # Obtener el nombre de la tabla sin el dataset
                if "." in config["Source"]["Table"]:
                    pure_table_name = config["Source"]["Table"].split(".")[-1]
                else:
                    pure_table_name = config["Source"]["Table"]
                    
                # Eliminar prefijos de dataset si están presentes
                if "_" in pure_table_name:
                    # Intentar detectar si el prefijo es un dataset
                    parts = pure_table_name.split("_", 1)
                    if len(parts) == 2 and parts[0] == config["Source"].get("Dataset"):
                        # Si el prefijo coincide con el dataset, eliminarlo
                        pure_table_name = parts[1]
                        print(f"Eliminando prefijo de dataset: {pure_table_name}")
                
                # Si empieza con dbo_ usar formato correcto
                if pure_table_name.startswith("dbo_"):
                    pure_table_name = "dbo." + pure_table_name[4:]
                    print(f"Corrigiendo formato de esquema: {pure_table_name}")
                # Si no tiene esquema, añadir dbo
                elif "." not in pure_table_name:
                    pure_table_name = f"dbo.{pure_table_name}"
                    print(f"Añadiendo esquema dbo: {pure_table_name}")
                    
                destination_table = pure_table_name
                # Actualizar la configuración
                if "Destination" in config:
                    config["Destination"]["Table"] = destination_table
            else:
                # Si no hay config["Source"]["Table"], intentar usar config["Destination"]["Table"]
                destination_table = config["Destination"].get("Table", "")
            
            print(f"Tabla de destino final (destination_table): {destination_table}")
            
            # Verificar si la tabla existe en SQL Server
            if destination_table:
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
                print(f"Añadiendo --source-table={source_table} al comando")
            else:
                error_msg = "ERROR: No se pudo determinar la tabla de origen (source_table está vacío)"
                print(error_msg)
                return False, error_msg
            
            # CORRECCIÓN AGRESIVA para forzar formato correcto de la tabla destino
            if destination_table:
                # Extraer solo el nombre puro de la tabla (sin dataset)
                if "." in destination_table:
                    parts = destination_table.split(".")
                    pure_table_name = parts[-1]
                    # Verificar si hay un prefijo de dataset
                    if len(parts) > 2 or (parts[0] != "dbo" and parts[0] != ""):
                        print(f"Corrigiendo nombre de tabla inválido: {destination_table}")
                        # Verificar si el nombre puro tiene prefijo dbo_
                        if pure_table_name.startswith("dbo_"):
                            pure_table_name = pure_table_name[4:]  # Eliminar prefijo dbo_
                            print(f"Eliminando prefijo dbo_ de la tabla: {pure_table_name}")
                        # Crear el nombre correcto
                        destination_table = f"dbo.{pure_table_name}"
                        # Actualizar en la configuración
                        if "Destination" in config and "Table" in config["Destination"]:
                            config["Destination"]["Table"] = destination_table
                elif "_" in destination_table:
                    # Si tiene formato dataset_table o dbo_table
                    parts = destination_table.split("_", 1)
                    if parts[0] != "dbo":
                        # Si el prefijo no es dbo
                        pure_table_name = parts[1] if len(parts) > 1 else destination_table
                        destination_table = f"dbo.{pure_table_name}"
                        print(f"Corrigiendo nombre de tabla con prefijo no-dbo: {destination_table}")
                        # Actualizar en la configuración
                        if "Destination" in config and "Table" in config["Destination"]:
                            config["Destination"]["Table"] = destination_table
                    else:
                        # Si tiene prefijo dbo_, cambiarlo a dbo.
                        pure_table_name = parts[1] if len(parts) > 1 else destination_table
                        destination_table = f"dbo.{pure_table_name}"
                        print(f"Cambiando dbo_ a dbo.: {destination_table}")
                        # Actualizar en la configuración
                        if "Destination" in config and "Table" in config["Destination"]:
                            config["Destination"]["Table"] = destination_table
                
                # Verificación final
                print(f"VERIFICACIÓN FINAL: Tabla destino = {destination_table}")
                cmd.extend(["--dest-table", destination_table])
                print(f"Añadiendo --dest-table={destination_table} al comando")
            else:
                print("Warning: No se ha especificado tabla de destino")
            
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
            # Mostrar información de diagnóstico
            print(f"Dataset de origen: {source_config.get('Dataset', 'No especificado')}")
            print(f"Procesando {len(tables)} tablas")
            
            # Verificar que el origen tenga la información mínima necesaria
            required_source_fields = ["type", "ProjectId", "Dataset", "credentials_path"]
            missing_fields = [f for f in required_source_fields if f not in source_config]
            if missing_fields:
                error_msg = f"Faltan campos obligatorios en la configuración de origen: {', '.join(missing_fields)}"
                print(f"ERROR: {error_msg}")
                return [{
                    "status": "error",
                    "details": error_msg
                }]
            
            # Preparar las configuraciones para cada tabla
            table_configs = []
            
            for i, table in enumerate(tables):
                try:
                    # Crear una copia de las configuraciones
                    table_source_config = source_config.copy()
                    table_dest_config = destination_config.copy()
                    
                    # Extraer el nombre real de la tabla (sin dataset)
                    if isinstance(table, dict) and "table_id" in table:
                        # Formato con información del ID de tabla
                        table_id = table["table_id"]
                        
                        # Asegurarse de que table_id no incluya el dataset
                        # Si tiene formato 'dataset.table', extraer solo 'table'
                        if "." in table_id:
                            pure_table_name = table_id.split(".")[-1]
                        else:
                            pure_table_name = table_id
                        
                        # IMPORTANTE: Verificar que no esté vacío
                        if not pure_table_name:
                            print(f"Warning: Tabla #{i} tiene un nombre vacío, saltando")
                            continue
                            
                        # Configuración para origen (BigQuery)
                        table_source_config["Table"] = f"{source_config['Dataset']}.{pure_table_name}"
                        
                        # CORREGIDO: Formatear correctamente la tabla destino
                        # Primero verificar si tiene prefijo dbo_
                        if pure_table_name.startswith("dbo_"):
                            # Convertir dbo_Tabla a dbo.Tabla
                            dest_table = "dbo." + pure_table_name[4:]
                        else:
                            # Simplemente añadir esquema dbo
                            dest_table = f"dbo.{pure_table_name}"
                            
                        table_dest_config["Table"] = dest_table
                        print(f"#{i}: Configurando tabla destino: {dest_table} (Origen: {table_source_config['Table']})")
                    else:
                        # Formato simple (string)
                        if isinstance(table, str):
                            table_name = table
                            
                            # Si está vacío, saltar
                            if not table_name.strip():
                                print(f"Warning: Tabla #{i} tiene un nombre vacío, saltando")
                                continue
                            
                            # Si tiene formato 'dataset.table', extraer solo 'table'
                            if "." in table_name:
                                pure_table_name = table_name.split(".")[-1]
                            else:
                                pure_table_name = table_name
                                
                            # Configuración para origen (BigQuery)
                            if "." not in table_name:
                                table_source_config["Table"] = f"{source_config['Dataset']}.{pure_table_name}"
                            else:
                                table_source_config["Table"] = table_name
                            
                            # CORREGIDO: Formatear correctamente la tabla destino
                            # Primero verificar si tiene prefijo dbo_
                            if pure_table_name.startswith("dbo_"):
                                # Convertir dbo_Tabla a dbo.Tabla
                                dest_table = "dbo." + pure_table_name[4:]
                            else:
                                # Simplemente añadir esquema dbo
                                dest_table = f"dbo.{pure_table_name}"
                                
                            table_dest_config["Table"] = dest_table
                            print(f"#{i}: Configurando tabla destino: {dest_table} (Origen: {table_source_config['Table']})")
                        else:
                            # Tipo desconocido
                            print(f"Warning: Tabla #{i} tiene un formato no reconocido: {type(table)}, saltando")
                            continue
                        
                        # Configurar la replicación para esta tabla
                        config = {
                            "Source": table_source_config,
                            "Destination": table_dest_config,
                            "schema_naming": schema_naming,
                            "yes": yes
                        }
                        
                        # Verificación final que la tabla tenga todo lo necesario
                        if "Table" not in config["Source"] or not config["Source"]["Table"]:
                            print(f"ERROR: Configuración incompleta para tabla #{i}, falta Table en Source")
                            continue
                        
                        if "Table" not in config["Destination"] or not config["Destination"]["Table"]:
                            print(f"ERROR: Configuración incompleta para tabla #{i}, falta Table en Destination")
                            continue
                        
                        # Agregar a la lista de configuraciones
                        table_configs.append((i, table, config))
                        print(f"Tabla #{i} configurada correctamente")
                        
                except Exception as e:
                    # Capturar errores específicos por tabla
                    table_name = table["table_id"] if isinstance(table, dict) and "table_id" in table else str(table)
                    error_msg = f"Error preparando configuración: {str(e)}"
                    print(f"ERROR en tabla #{i} ({table_name}): {error_msg}")
                    results.append({
                        "table_index": i,
                        "table_name": table_name,
                        "status": "error",
                        "details": error_msg
                    })
            
            # Verificar que tengamos tablas para procesar
            if not table_configs:
                return [{
                    "status": "error", 
                    "details": "No se encontraron tablas válidas para procesar"
                }]
            
            print(f"Procesando {len(table_configs)} tablas configuradas correctamente")
            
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
            error_msg = f"Error general en la replicación de dataset: {str(e)}"
            logging.error(error_msg)
            print(f"ERROR GENERAL: {error_msg}")
            return [{
                "status": "error",
                "details": error_msg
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
