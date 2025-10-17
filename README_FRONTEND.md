# SEAMSA Frontend + FastAPI

Este repo ya contiene:
- Backend FastAPI (servicio `ingest-api`) exponiendo `POST /tables/replicate` en `http://localhost:8001`.
- Frontend React (Vite) en `frontend/` con un formulario para ejecutar la réplica y un cuadro de Resumen.

## Ejecutar en local (sin Docker)

1) Backend
```
uvicorn app_ingest.main:app --host 0.0.0.0 --port 8001
```

2) Frontend
```
cd frontend
npm i
npm run dev
```
Abrir `http://localhost:5173`.

Para cambiar la URL del backend en dev usa la variable:
```
VITE_API_BASE_URL=http://localhost:8001
```

## Ejecutar con Docker Compose

```
docker compose up --build
```
- Backend: `http://localhost:8001`
- Frontend (servido por Nginx): `http://localhost:5173`

## Uso en la UI
- Completa los campos: proyecto, dataset y tabla de BigQuery; servidor, base de datos y tabla (con esquema) de SQL Server.
- Presiona "Ejecutar Réplica". El panel de Resumen mostrará estado y detalles devueltos por la API.

## Producción
- Restringe CORS en FastAPI a los dominios del front.
- Configura `VITE_API_BASE_URL` al dominio/puerto público del backend (si el front se sirve aparte).
- Considera un patrón de jobs si la réplica tarda mucho.


