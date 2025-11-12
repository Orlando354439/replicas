from jinja2 import Template
import os
import re
import logging
logger = logging.getLogger(__name__)
# ============================================================================
# CONFIGURACIÓN COMÚN PARA TODOS LOS DAGs
# ============================================================================
COMMON_CONFIG = {
    "owner": "airflow",
    "email_on_failure": "False",
    "retries": 3,
    "retry_delay_minutes": 5,
    "execution_timeout_minutes": 30,
    "dagrun_timeout_hours": 1,
    "max_active_tasks": 1,
    "backend_url": "http://ingest-api:8001",  # URL del API de replicación
    "start_year": 2024,
    "start_month": 1,
    "start_day": 1,
    "catchup": "False",
    "max_active_runs": 1,
    "task_execution_timeout": 20
}

# ============================================================================
# FUNCIONES
# ============================================================================

def sanitize_name(name):
    """
    Convierte el nombre de la tabla en un nombre válido para task_id y dag_id.
    Reemplaza caracteres especiales por guiones bajos.
    """
    logger.debug(f"Sanitizing table name: {name}")
    sanitized = re.sub(r'[^a-zA-Z0-9_]', '_', name).lower()
    logger.debug(f"Sanitized name: {sanitized}")
    return sanitized

def dag_exists(source_table):
    """
    Verifica si ya existe un DAG para la tabla especificada.
    
    Args:
        source_table (str): Nombre de la tabla origen
        
    Returns:
        dict: {
            "exists": bool,
            "dag_id": str,
            "file_path": str or None
        }
    """
    logger.info(f"Checking if DAG exists for table: {source_table}")
    source_table_safe = sanitize_name(source_table)
    dag_id = f"repl_{source_table_safe}"
    # Ubicación relativa al repositorio: ../scheduler/dags desde este módulo
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    output_dir = os.path.normpath(os.path.join(repo_root, 'scheduler', 'dags'))
    file_path = os.path.join(output_dir, f"{dag_id}.py")
    
    exists = os.path.exists(file_path)
    logger.info(f"DAG file check - Path: {file_path}, Exists: {exists}")
    
    result = {
        "exists": exists,
        "dag_id": dag_id,
        "file_path": file_path if exists else None
    }
    logger.debug(f"dag_exists result: {result}")
    return result

def generate_dag(
    source_project,
    source_dataset,
    source_table,
    dest_server,
    dest_database,
    dest_table,
    schedule,
    backend_url
):
    """
    Genera un DAG individual para replicar una tabla específica.
    Solo crea el DAG si no existe previamente.
    
    Args:
        project_id (str): ID del proyecto de GCP
        source_dataset (str): Dataset de BigQuery origen
        source_table (str): Nombre de la tabla origen
        dest_server (str): Servidor SQL Server destino
        dest_database (str): Base de datos SQL Server destino
        dest_table (str): Tabla destino (con esquema)
        schedule (str): Cron expression para el schedule
        backend_url (str, optional): URL del backend (sobrescribe COMMON_CONFIG)
        
    Returns:
        dict: Información del resultado con:
            - success (bool): True si se generó correctamente
            - dag_id (str): ID del DAG
            - message (str): Mensaje descriptivo
            - filename (str): Nombre del archivo .py generado (solo si success=True)
            - output_path (str): Ruta completa al archivo (solo si success=True)
            - already_exists (bool): True si el DAG ya existía
    """
    logger.info(f"Generating DAG for table: {source_table} from dataset: {source_dataset}")
    logger.debug(f"DAG generation parameters: project_id={source_project}, dest_server={dest_server}, "
                f"dest_database={dest_database}, dest_table={dest_table}, schedule={schedule}")
    try:
        # Verificar si el DAG ya existe
        check = dag_exists(source_table)
        
        if check["exists"]:
            logger.warning(f"DAG already exists for table {source_table}")
            return {
                "success": False,
                "already_exists": True,
                "dag_id": check["dag_id"],
                "file_path": check["file_path"],
                "message": f"El DAG '{check['dag_id']}' ya existe para la tabla '{source_table}'",
                "config": {
                    "source_project": source_project,
                    "source_dataset": source_dataset,
                    "source_table": source_table
                }
            }
        
        # Leer el template
        template_path = os.path.join(os.path.dirname(__file__), 'template', 'default_dag.py.j2')
        logger.debug(f"Loading DAG template from: {template_path}")
        
        if not os.path.exists(template_path):
            logger.error(f"DAG template not found at: {template_path}")
            raise FileNotFoundError(f"Template no encontrado: {template_path}")
        
        with open(template_path, 'r', encoding='utf-8') as f:
            template_content = f.read()
        
        template = Template(template_content)
        logger.debug("DAG template loaded successfully")
        
        # Nombre seguro para el DAG
        source_table_safe = sanitize_name(source_table)
        dag_id = f"repl_{source_table_safe}"
        
        # Configuración específica para este DAG
        dag_config = {
            **COMMON_CONFIG,
            "dag_id": dag_id,
            # Parámetros del endpoint /tables/replicate
            "source_project": source_project,
            "source_dataset": source_dataset,
            "source_table": source_table,
            "dest_server": dest_server,
            "dest_database": dest_database,
            "dest_table": dest_table,
            "reference_table": 'None',
            # Configuración del DAG
            "schedule_interval": schedule,
            "description": f"Replicación de {source_table} desde {source_dataset}",
            "source_table_safe": source_table_safe,
            "tags": str(['replication', 'auto-generated', source_dataset, source_table]),
            # Asegurarse de que el backend_url sea el correcto
            "backend_url": backend_url if backend_url else COMMON_CONFIG['backend_url']
        }
        
        # Sobrescribir backend_url si se proporciona
        if backend_url:
            logger.info(f"Using custom backend URL: {backend_url}")
            dag_config["backend_url"] = backend_url
        else:
            logger.debug(f"Using default backend URL: {COMMON_CONFIG['backend_url']}")
        
        # Renderizar el template
        logger.debug("Rendering DAG template with config")
        dag_code = template.render(**dag_config)
        
        # Directorio de DAGs de Airflow (ruta relativa y portátil)
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
        output_dir = os.path.normpath(os.path.join(repo_root, 'scheduler', 'dags'))
        logger.debug(f"Creating DAGs directory if not exists: {output_dir}")
        os.makedirs(output_dir, exist_ok=True)
            
        # Guardar el DAG generado
        output_filename = f"{dag_id}.py"
        output_path = os.path.join(output_dir, output_filename)
        logger.info(f"Writing DAG file to: {output_path}")
        
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(dag_code)
        
        logger.info(f"Successfully created DAG file: {output_filename}")
        
        # Información del resultado
        result = {
            "success": True,
            "already_exists": False,
            "dag_id": dag_id,
            "filename": output_filename,
            "output_path": output_path,
            "message": f"DAG '{dag_id}' creado correctamente",
            "config": {
                "source_project": source_project,
                "source_dataset": source_dataset,
                "source_table": source_table,
                "dest_server": dest_server,
                "dest_database": dest_database,
                "dest_table": dest_table,
                "schedule": schedule
            }
        }
        
        return result
        
    except Exception as e:
        logger.error(f"Error generating DAG for table {source_table}: {str(e)}", exc_info=True)
        return {
            "success": False,
            "already_exists": False,
            "error": str(e),
            "message": f"Error al generar DAG: {str(e)}",
            "config": {
                "source_project": source_project,
                "source_dataset": source_dataset,
                "source_table": source_table
            }
        }