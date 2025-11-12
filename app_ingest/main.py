from fastapi import FastAPI, HTTPException, status, Query
from fastapi.middleware.cors import CORSMiddleware
import logging
import os
from dotenv import load_dotenv
from app_ingest.ingest_tables import IngestTables
from app_ingest.modelos import ReplicationRequest
from google.cloud import secretmanager
import httpx

# Cargar variables de entorno
load_dotenv()

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


app = FastAPI(title="Ingest API", description="API para ingest de datos")

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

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
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error al obtener el secreto: {str(e)}"
        )

# Endpoints para Tables
@app.post("/tables/replicate")
async def replicate_tables(request: ReplicationRequest):
    """
    Endpoint para replicación de tablas individuales de BigQuery a SQL Server.
    
    Este endpoint permite replicar una tabla específica desde BigQuery a SQL Server, con las siguientes características:
    - Especificación completa del origen (proyecto, dataset y tabla en BigQuery)
    - Especificación del destino (servidor, base de datos y tabla en SQL Server)
    - Opción de usar una tabla de referencia para la estructura
    - Control sobre la estrategia de nombrado del esquema
    
    Args:
        request (ReplicationRequest): Objeto que contiene:
            - source_project: Proyecto de BigQuery origen
            - source_dataset: Dataset de BigQuery origen
            - source_table: Nombre de la tabla origen
            - dest_server: Nombre del servidor SQL Server destino
            - dest_database: Nombre de la base de datos SQL Server destino
            - dest_table: Nombre de la tabla destino (incluyendo esquema)
            - reference_table: (Opcional) Tabla de referencia en SQL Server
            - schema_naming: Estrategia de nombrado (por defecto "direct")
    
    Returns:
        dict: Resultado de la operación con:
            - success: bool indicando si la operación fue exitosa
            - message: Mensaje descriptivo del resultado
            - details: Detalles adicionales de la operación
    
    Raises:
        HTTPException: Si ocurre algún error durante la replicación
    
    Example:
        json
        {
            "source_project": "mi-proyecto-bq",
            "source_dataset": "mi_dataset",
            "source_table": "mi_tabla",
            "dest_server": "mi-servidor-sql",
            "dest_database": "mi-base-datos",
            "dest_table": "dbo.mi_tabla_destino",
            "reference_table": "dbo.tabla_referencia",
            "schema_naming": "direct"
        }
        
    """
    logger.info(f"Iniciando replicación de tablas: {request}")
    try:
        ingest_tables = IngestTables()
        logger.info(f"Replicando tabla {request.source_project}.{request.source_dataset}.{request.source_table} a {request.dest_database}.{request.dest_table}")
        result = await ingest_tables.replicate(
            source_project=request.source_project,
            source_dataset=request.source_dataset,
            source_table=request.source_table,
            dest_server=request.dest_server,
            dest_database=request.dest_database,
            dest_table=request.dest_table,
            schedule=request.schedule
        )

        logger.info(f"Replicación de tablas completada exitosamente: {result}")
        return result
    except Exception as e:
        logger.error(f"Error en replicación de tablas: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=str(e)
        )


# ------------------------- Airflow -------------------------
AIRFLOW_BASE_URL = os.getenv("AIRFLOW_BASE_URL", "http://airflow-webserver:8080")
AIRFLOW_USER = os.getenv("AIRFLOW_USER", "airflow")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "airflow")

@app.get("/airflow/dag-status")
async def airflow_dag_status(dag_id: str = Query(..., description="ID del DAG en Airflow")):
    """
    Retorna el estado del último run del DAG y la última ejecución exitosa.
    """
    try:
        auth = (AIRFLOW_USER, AIRFLOW_PASSWORD)
        async with httpx.AsyncClient(timeout=10.0) as client:
            # Última corrida (cualquier estado) ordenada por start_date desc
            r = await client.get(f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns?limit=1&order_by=-start_date", auth=auth)
            if r.status_code >= 400:
                logger.error(f"Airflow dagRuns error: {r.status_code} {r.text}")
                raise HTTPException(status_code=500, detail="No se pudo consultar Airflow")
            runs = r.json().get("dag_runs", [])
            if not runs:
                return {"dag_id": dag_id, "status": "unknown", "lastSuccess": "N/D"}

            last = runs[0]
            state = last.get("state", "").lower()
            status_label = "running" if state == "running" else ("ok" if state == "success" else "error")

            # Última ejecución exitosa
            rs = await client.get(f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns?state=success&limit=1&order_by=-start_date", auth=auth)
            last_success = "N/D"
            if rs.status_code < 400:
                arr = rs.json().get("dag_runs", [])
                if arr:
                    last_success = arr[0].get("start_date") or arr[0].get("execution_date") or "N/D"

            return {"dag_id": dag_id, "status": status_label, "lastSuccess": last_success}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error consultando Airflow")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/airflow/dag-runs")
async def airflow_dag_runs(
    dag_id: str = Query(..., description="ID del DAG en Airflow"),
    limit: int = Query(20, ge=1, le=100, description="Cantidad de corridas a devolver")
):
    """
    Lista corridas recientes de un DAG (simplificado para UI).
    """
    try:
        auth = (AIRFLOW_USER, AIRFLOW_PASSWORD)
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns?limit={limit}&order_by=-start_date", auth=auth)
            if r.status_code >= 400:
                logger.error(f"Airflow dagRuns error: {r.status_code} {r.text}")
                raise HTTPException(status_code=500, detail="No se pudo consultar el historial en Airflow")
            runs = r.json().get("dag_runs", [])
            simplified = []
            for run in runs:
                dag_run_id = run.get("dag_run_id") or run.get("run_id") or run.get("id")
                state = (run.get("state") or "").lower()
                start_date = run.get("start_date") or run.get("execution_date")
                end_date = run.get("end_date")
                simplified.append({
                    "dag_id": dag_id,
                    "dag_run_id": dag_run_id,
                    "state": state,
                    "start_date": start_date,
                    "end_date": end_date,
                })
            return {"dag_id": dag_id, "items": simplified}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error consultando Airflow dag-runs")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/airflow/dag-run-logs")
async def airflow_dag_run_logs(
    dag_id: str = Query(..., description="ID del DAG en Airflow"),
    dag_run_id: str = Query(..., description="ID de la corrida (dag_run_id)"),
):
    """
    Devuelve logs (texto) de la corrida del DAG. Toma el primer task instance y su último intento.
    """
    try:
        auth = (AIRFLOW_USER, AIRFLOW_PASSWORD)
        async with httpx.AsyncClient(timeout=15.0) as client:
            # Listar task instances del dag_run
            r = await client.get(
                f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
                auth=auth
            )
            if r.status_code >= 400:
                logger.error(f"Airflow taskInstances error: {r.status_code} {r.text}")
                raise HTTPException(status_code=500, detail="No se pudo obtener task instances")
            items = r.json().get("task_instances", [])
            if not items:
                return {"dag_id": dag_id, "dag_run_id": dag_run_id, "content": "No hay tasks ni logs disponibles."}

            # Elegir un task representativo: running/failed/success prioritarios; si no, el primero
            preferred_states = {"running", "failed", "success", "up_for_retry", "upstream_failed"}
            ti = next((t for t in items if (t.get("state") or "").lower() in preferred_states), items[0])
            task_id = ti.get("task_id")
            try_number = ti.get("try_number") or 1

            # Obtener logs del intento
            log_res = await client.get(
                f"{AIRFLOW_BASE_URL}/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
                auth=auth,
                headers={"Accept": "application/json"}  # pedir JSON para tener {"content": "..."}; caeremos a .text si no
            )
            if log_res.status_code >= 400:
                logger.error(f"Airflow logs error: {log_res.status_code} {log_res.text}")
                raise HTTPException(status_code=500, detail="No se pudo obtener los logs del task")

            # Intentar JSON; si no, usar texto plano
            content = None
            try:
                data = log_res.json()
                if isinstance(data, dict):
                    content = data.get("content")
            except Exception:
                content = None

            if not content:
                content = log_res.text or "Logs vacíos."

            if not content:
                content = "Logs vacíos."

            return {"dag_id": dag_id, "dag_run_id": dag_run_id, "task_id": task_id, "try_number": try_number, "content": content}
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error consultando logs de Airflow")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    logger.info("Iniciando servidor FastAPI...")
    import uvicorn
    port = int(os.getenv("PORT", 8080))
    uvicorn.run(app, host="0.0.0.0", port=port)