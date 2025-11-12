import React, { useMemo } from 'react'
import { useAppData } from './AppDataContext.jsx'

// Polling se hace en AppDataContext
function StatusBadge({ status }) {
  const variant = status === 'ok' ? 'success' : status === 'error' ? 'danger' : status === 'warning' ? 'warning' : 'neutral'
  const label = status === 'ok' ? 'Activo' : status === 'error' ? 'Error' : status === 'warning' ? 'Atención' : 'N/D'
  return <span className={'status-badge ' + variant}>{label}</span>
}

export default function DashboardGeneral() {
  const { connections, dagStatus, dagRuns } = useAppData()
  const summary = useMemo(() => {
    // Calcular a partir de corridas reales del DAG (dagRuns)
    const total = dagRuns.length
    const okCount = dagRuns.filter((r) => (r.state || '').toLowerCase() === 'success').length
    const errorCount = dagRuns.filter((r) => {
      const s = (r.state || '').toLowerCase()
      return s && s !== 'success' && s !== 'running' && s !== 'queued'
    }).length
    const percent = total > 0 ? Math.round((okCount / total) * 100) : 0
    const hasErrors = errorCount > 0
    return { total, okCount, errorCount, percent, hasErrors }
  }, [dagRuns])

  return (
    <div className="content">
      <h2>Dashboard General</h2>

      <section className="panel">
        <h3>Métrica</h3>
        <div className="tiles-2">
          <div className="card metric-card">
            <div className="card-title">Avance de replicación</div>
            <div className="metric-value">
              {summary.total === 0 ? 'N/D' : (summary.percent + '%')}
            </div>
            <div className="metric-sub">
              {summary.total === 0
                ? 'Sin ejecuciones todavía'
                : (summary.okCount + '/' + summary.total + ' con éxito' + (summary.hasErrors ? ' (con errores)' : ''))}
            </div>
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
                <StatusBadge status={connections.bigquery ? 'ok' : 'error'} />
              </div>
              <div className="status-row">
                <span className="status-label">SQL Server</span>
                <StatusBadge status={connections.sqlserver ? 'ok' : 'error'} />
              </div>
            </div>
          </div>

          <div className="card">
            <div className="card-title">Estado del DAG de Airflow</div>
            <div className="status-center" style={{ marginBottom: 8 }}>
              <div style={{ fontSize: 12, color: '#94a3b8' }}>DAG: {dagStatus.dagName || 'N/D'}</div>
            </div>
            <div className="status-center">
              <StatusBadge status={dagStatus.status || 'unknown'} />
            </div>
          </div>

          <div className="card">
            <div className="card-title">Última ejecución exitosa</div>
            <div className="last-success">{dagStatus.lastSuccess || 'N/D'}</div>
          </div>
        </div>
      </section>
    </div>
  )
}