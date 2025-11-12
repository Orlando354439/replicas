import React, { useMemo, useState } from 'react'
import DashboardGeneral from './DashboardGeneral.jsx'
import VistaTareas from './vista_tareas.jsx'
import { AppDataProvider, useAppData } from './AppDataContext.jsx'
import ErrorBoundary from './ErrorBoundary.jsx'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8001'

function Header({ current }) {
  return (
    <header className="header">
      <div className="brand">SEAMSA</div>
      <div className="current">{current}</div>
    </header>
  )
}

function Sidebar({ current, onNavigate }) {
  const items = [
    'Panel de control manual',
    'Vista de tareas',
    'Dashboards General',
  ]
  return (
    <aside className="sidebar">
      {items.map((label) => (
        <button
          key={label}
          className={'nav-item ' + (current === label ? 'active' : '')}
          onClick={() => onNavigate(label)}
        >
          {label}
        </button>
      ))}
    </aside>
  )
}

function ReplicationSummary() {
  const { addJob } = useAppData()
  const [form, setForm] = useState({
    source_project: '',
    source_dataset: '',
    source_table: '',
    dest_server: '',
    dest_database: '',
    dest_table: '',
    schedule: '',
    schema_naming: 'direct',
  })
  const [loading, setLoading] = useState(false)
  const [result, setResult] = useState(null)
  const [error, setError] = useState('')

  const canSubmit = useMemo(() => {
    return (
      form.source_project &&
      form.source_dataset &&
      form.source_table &&
      form.dest_server &&
      form.dest_database &&
      form.dest_table
    )
  }, [form])

  const onChange = (e) => {
    const { name, value } = e.target
    setForm((f) => ({ ...f, [name]: value }))
  }

  const onSubmit = async (e) => {
    e.preventDefault()
    setLoading(true)
    setError('')
    setResult(null)
    try {
      const res = await fetch(`${API_BASE}/tables/replicate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(form),
      })
      const data = await res.json()
      if (!res.ok || data.success === false) {
        throw new Error(data.detail || data.message || 'Error en replicación')
      }
      setResult({
        tabla: form.source_project + '.' + form.source_dataset + '.' + form.source_table + ' -> ' + form.dest_database + '.' + form.dest_table,
        estado: data.message,
        detalles: data.details,
      })
      // Publicar job en el contexto para Dashboard y Vista de tareas
      const start = new Date()
      const end = new Date()
      addJob({
        id: Math.floor(Math.random() * 100000),
        inicio: start.toLocaleString(),
        fin: end.toLocaleString(),
        tabla: form.source_dataset + '.' + form.source_table,
        estado: 'Éxito',
        duracion: 'N/D',
        logs: false,
        dagName: form.source_dataset + '.' + form.source_table,
      })
    } catch (err) {
      setError(err.message)
      // Publicar job con error
      const start = new Date()
      addJob({
        id: Math.floor(Math.random() * 100000),
        inicio: start.toLocaleString(),
        fin: null,
        tabla: form.source_dataset + '.' + form.source_table,
        estado: 'Error',
        duracion: null,
        logs: false,
        dagName: form.source_dataset + '.' + form.source_table,
      })
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="content">
      <h2>Replicar</h2>
      <form className="form" onSubmit={onSubmit}>
        <div className="row">
          <div className="field">
            <label>Proyecto (BigQuery)</label>
            <input name="source_project" value={form.source_project} onChange={onChange} placeholder="mi-proyecto" />
          </div>
          <div className="field">
            <label>Dataset (BigQuery)</label>
            <input name="source_dataset" value={form.source_dataset} onChange={onChange} placeholder="mi_dataset" />
          </div>
          <div className="field">
            <label>Tabla (BigQuery)</label>
            <input name="source_table" value={form.source_table} onChange={onChange} placeholder="mi_tabla" />
          </div>
        </div>

        <div className="row">
          <div className="field">
            <label>Servidor (SQL Server)</label>
            <input name="dest_server" value={form.dest_server} onChange={onChange} placeholder="MI_SQL_SERVER" />
          </div>
          <div className="field">
            <label>Base de datos (SQL Server)</label>
            <input name="dest_database" value={form.dest_database} onChange={onChange} placeholder="MiBase" />
          </div>
          <div className="field">
            <label>Tabla destino (esquema.tabla)</label>
            <input name="dest_table" value={form.dest_table} onChange={onChange} placeholder="dbo.mi_tabla_destino" />
          </div>
        </div>

        <div className="row">
          <div className="field">
            <label>Schedule (cron)</label>
            <input name="schedule" value={form.schedule} onChange={onChange} placeholder="Ej: 0 2 * * * (opcional)" />
          </div>
          <div className="field"></div>
          <div className="field"></div>
        </div>

        <div className="actions">
          <button type="submit" disabled={!canSubmit || loading}>{loading ? 'Ejecutando…' : 'Ejecutar Réplica'}</button>
        </div>
      </form>

      <section className="summary">
        <h3>Resumen</h3>
        {error && <div className="error">{error}</div>}
        {!error && result && (
          <div className="summary-grid">
            <div>
              <label>Tabla replicada</label>
              <div className="box">{result.tabla}</div>
            </div>
            <div>
              <label>Tamaño</label>
              <div className="box">N/D</div>
            </div>
            <div>
              <label>Tiempo de réplica</label>
              <div className="box">N/D</div>
            </div>
            <div>
              <label>Estado</label>
              <div className="box">{result.estado}</div>
            </div>
          </div>
        )}
        {!error && !result && <div className="empty">Completa el formulario y ejecuta la réplica.</div>}
      </section>
    </div>
  )
}

export default function App() {
  const [current, setCurrent] = useState('Panel de control manual')
  return (
    <AppDataProvider>
      <div className="layout">
        <Header current={`${current}`} />
        <div className="main">
          <Sidebar current={current} onNavigate={setCurrent} />
          {current === 'Panel de control manual' && (
            <ErrorBoundary>
              <ReplicationSummary />
            </ErrorBoundary>
          )}
          {current === 'Dashboards General' && (
            <ErrorBoundary>
              <DashboardGeneral />
            </ErrorBoundary>
          )}
          {current === 'Vista de tareas' && (
            <ErrorBoundary>
              <VistaTareas />
            </ErrorBoundary>
          )}
        </div>
      </div>
    </AppDataProvider>
  )
}