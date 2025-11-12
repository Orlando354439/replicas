import requests
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Configurar logging
logger = logging.getLogger(__name__)

# Configuración predeterminada del DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
    'dagrun_timeout': timedelta(hours=1),
    'max_active_tasks': 1
}

# URL de tu backend
BACKEND_URL = "http://ingest-api:8001"

# Configuración de la tabla a replicar
REPLICATION_CONFIG = {
    "source_project": "clever-bounty-458818-m1",
    "source_dataset": "CSVDEV",
    "source_table": "dbo_deathswar",
    "dest_server": "host.docker.internal",
    "dest_database": "SYNCTAB",
    "dest_table": "dbo.deathswarPRUNO",
    "schedule": ""
}

def replicate_table(**kwargs):
    """
    Invoca el endpoint de replicación de tablas individuales.
    Endpoint: POST /tables/replicate
    """
    full_url = f"{BACKEND_URL.rstrip('/')}/tables/replicate"
    
    try:
        headers = {
            'Content-Type': 'application/json'
        }
        
        # Parámetros exactos que espera el endpoint /tables/replicate
        params = {
            'source_project': REPLICATION_CONFIG['source_project'],
            'source_dataset': REPLICATION_CONFIG['source_dataset'],
            'source_table': REPLICATION_CONFIG['source_table'],
            'dest_server': REPLICATION_CONFIG['dest_server'],
            'dest_database': REPLICATION_CONFIG['dest_database'],
            'dest_table': REPLICATION_CONFIG['dest_table'],
            'schedule': REPLICATION_CONFIG['schedule']
        }
        
        logger.info(f"Llamando a: {full_url}")
        logger.info(f"Replicando: {params['source_project']}.{params['source_dataset']}.{params['source_table']}")
        logger.info(f"Destino: {params['dest_database']}.{params['dest_table']}")
        logger.info(f"Parámetros completos: {params}")
        
        response = requests.post(full_url, headers=headers, json=params)
        
        if response.status_code >= 400:
            logger.error(f"Error en la replicación:\nCódigo: {response.status_code}\nRespuesta: {response.text}")
            raise Exception(f'Error {response.status_code} al invocar replicación: {response.text}')
        
        logger.info(f"Replicación completada con éxito")
        logger.info(f"Respuesta: {response.text[:500]}")
        return {"text_response": response.text}
        
    except Exception as e:
        logger.error(f"Error en la replicación: {str(e)}")
        raise

# Definición del DAG
with DAG(
    'repl_dbo_deathswar',
    default_args=default_args,
    description='Replicación de dbo_deathswar desde CSVDEV',
    schedule_interval='*/10 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['replication', 'auto-generated', 'CSVDEV', 'dbo_deathswar'],
) as dag:
    
    # Tarea de inicio
    start_task = EmptyOperator(
        task_id='start',
        dag=dag
    )
    
    # Tarea de replicación
    replicate_task = PythonOperator(
        task_id='replicate_dbo_deathswar',
        python_callable=replicate_table,
        execution_timeout=timedelta(minutes=20),
        provide_context=True,
        dag=dag
    )
    
    # Tarea de fin
    end_task = EmptyOperator(
        task_id='end',
        dag=dag
    )

start_task >> replicate_task >> end_task