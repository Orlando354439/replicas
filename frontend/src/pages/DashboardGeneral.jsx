import React, { useEffect, useState } from 'react'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8001'

function StatusBadge({ status }) {
  const variant = status === 'ok' ? 'success' : status === 'error' ? 'danger' : status === 'warning' ? 'warning' : 'neutral'
  const label = status === 'ok' ? 'Activo' : status === 'error' ? 'Error' : status === 'warning' ? 'Atención' : 'N/D'
  return <span className={`status-badge ${variant}`}>{label}</span>
}

export default function DashboardGeneral() {
  const [status, setStatus] = useState({
    bigquery: 'unknown',
    sqlserver: 'unknown',
    airflow: 'unknown',
    lastSuccess: 'N/D',
  })

  useEffect(() => {
    let mounted = true
    async function load() {
      const next = { bigquery: 'unknown', sqlserver: 'unknown', airflow: 'unknown', lastSuccess: 'N/D' }
      // Conexiones (si el backend expone futuros endpoints)
      try {
        const res = await fetch(`${API_BASE}/health/connections`)
        if (res.ok) {
          const data = await res.json()
          next.bigquery = data.bigquery ? 'ok' : 'error'
          next.sqlserver = data.sqlserver ? 'ok' : 'error'
        }
      } catch (_) {}

      // Estado DAG de Airflow (endpoint futuro sugerido)
      try {
        const res2 = await fetch(`${API_BASE}/airflow/dag-status`)
        if (res2.ok) {
          const data2 = await res2.json()
          next.airflow = data2.status === 'running' ? 'ok' : data2.status === 'error' ? 'error' : 'warning'
          if (data2.lastSuccess) next.lastSuccess = data2.lastSuccess
        }
      } catch (_) {}

      if (mounted) setStatus(next)
    }
    load()
    return () => {
      mounted = false
    }
  }, [])

  return (
    <div className="content">
      <h2>Dashboard General</h2>

      <section className="panel">
        <h3>Métricas</h3>
        <div className="tiles-2">
          <div className="card metric-card">
            <div className="card-title">Métrica 1</div>
            <div className="metric-value">—</div>
          </div>
          <div className="card metric-card">
            <div className="card-title">Métrica 2</div>
            <div className="metric-value">—</div>
          </div>
        </div>
      </section>

      <section className="panel">
        <h3>Indicadores de Estado</h3>
        <div className="tiles-3">
          <div className="card">
            <div className="card-title">Estado de conexión</div>
            <div className="status-list">
              <div className="status-row">
                <span className="status-label">BigQuery</span>
                <StatusBadge status={status.bigquery} />
              </div>
              <div className="status-row">
                <span className="status-label">SQL Server</span>
                <StatusBadge status={status.sqlserver} />
              </div>
            </div>
          </div>

          <div className="card">
            <div className="card-title">Estado del DAG de Airflow</div>
            <div className="status-center">
              <StatusBadge status={status.airflow} />
            </div>
          </div>

          <div className="card">
            <div className="card-title">Última ejecución exitosa</div>
            <div className="last-success">{status.lastSuccess}</div>
          </div>
        </div>
      </section>
    </div>
  )
}


