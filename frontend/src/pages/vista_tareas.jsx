import React, { useState, useMemo, useEffect } from 'react'
import { useAppData } from './AppDataContext.jsx'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8001'
const DAG_ID = import.meta.env.VITE_AIRFLOW_DAG_ID ?? 'repl_dbo_deathswar'

function StatusBadge({ estado }) {
  const variant = /éxito|exito/i.test(estado) ? 'ok' 
                : /curso|running|progreso/i.test(estado) ? 'running'
                : 'fail'
  return <span className={'status ' + variant}>{estado}</span>
}

const styles = `
  /* ======= Paleta y tipografías ======= */
  :root{
    --bg-main: #0b1220;
    --bg-elev: #111827;
    --bg-elev-2:#0f172a;
    --surface:#111827;
    --surface-2:#0b1220;
    --text-1:#e5e7eb;
    --text-2:#94a3b8;
    --brand:#60a5fa;
    --brand-strong:#3b82f6;
    --muted:#1f2937;
    --ok:#22c55e;
    --warn:#f59e0b;
    --danger:#ef4444;
    --focus:#7dd3fc;
    --radius:14px;
    --radius-sm:10px;
  }

  @media (prefers-color-scheme: light){
    :root{ color-scheme: dark; }
  }

  *{ box-sizing:border-box; }
  html, body, #root{ height:100%; }
  body{
    margin:0; background:var(--bg-main); color:var(--text-1);
    font: 14px/1.4 "Inter", system-ui, -apple-system, Segoe UI, Roboto, Ubuntu, Cantarell, Noto Sans, "Helvetica Neue", Arial, "Apple Color Emoji", "Segoe UI Emoji";
  }

  .content{ 
    padding:22px; 
    overflow:auto; 
  }

  h2 {
    margin: 0 0 24px 0;
    font-size: 24px;
    font-weight: 800;
  }

  h3 {
    margin: 0 0 16px 0;
    font-size: 18px;
    font-weight: 600;
    color: var(--text-2);
  }

  .panel {
    margin-bottom: 32px;
  }

  /* ======= Tarjetas y contenedores ======= */
  .card{ 
    background:var(--surface); 
    border:1px solid var(--muted); 
    border-radius:var(--radius); 
    padding:18px; 
  }
  .card + .card{ margin-top:18px; }
  .card-title{ 
    margin:0 0 16px 0; 
    font-size:16px; 
    font-weight:600;
    color: var(--text-2);
  }

  /* ======= Vista de Tareas (Job Monitor) ======= */
  .monitor-layout{ 
    display:grid; 
    grid-template-columns: 1.2fr .8fr; 
    gap:18px; 
  }
  /* Permitir que cada tarjeta del grid pueda encogerse sin empujar a la otra columna */
  .monitor-layout > .card { min-width: 0; }

  .table{ 
    width:100%;
    border-collapse:separate; 
    border-spacing:0; 
    border:1px solid var(--muted); 
    border-radius:var(--radius-sm);
    table-layout: fixed;           /* evita que el contenido expanda el layout */
    display: block;                /* permite scroll horizontal sin romper el grid */
    overflow-x: auto;
    max-width: 100%;
  }
  .table thead th{ 
    background:#0d1628; 
    text-align:left; 
    font-weight:600; 
    font-size:12px; 
    letter-spacing:.3px; 
    padding:12px; 
    color:var(--text-2); 
    border-bottom:1px solid var(--muted);
    white-space: nowrap;           /* mantiene una fila compacta y scrolleable */
  }
  .table tbody td{ 
    padding:12px; 
    border-bottom:1px solid var(--muted);
    white-space: nowrap; 
  }
  .table tbody tr:hover{ 
    background:rgba(96,165,250,.06); 
  }
  
  .status{ 
    font-weight:600;
    font-size: 13px;
    padding: 4px 8px;
    border-radius: 4px;
  }
  .status.ok{ 
    color: var(--ok);
    background: rgba(34,197,94,.1);
  }
  .status.running{ 
    color: var(--warn);
    background: rgba(245,158,11,.1);
  }
  .status.fail{ 
    color: var(--danger);
    background: rgba(239,68,68,.1);
  }

  .logs{ 
    min-height:220px;
    max-height:360px;
    display:block;
    overflow-x:auto;
    overflow-y:auto;
    white-space:pre;
    padding:12px;
    color:var(--text-2);
    border:1px dashed var(--muted);
    border-radius:var(--radius-sm);
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace;
    max-width:100%;
    box-sizing:border-box;
  }

  .details{ display:grid; gap:10px; }
  .pill{ 
    padding:10px 12px; 
    border:1px solid var(--muted); 
    border-radius:10px; 
    background:#0b1220; 
  }

  .details-section {
    display: flex;
    flex-direction: column;
    gap: 16px;
    min-width: 0;
  }
  .details-section > .card { min-width: 0; }

  /* ======= Responsivo ======= */
  @media (max-width: 1100px){
    .monitor-layout{ grid-template-columns: 1fr; }
  }
`

export default function VistaTareas(){
  const { jobs, dagRuns } = useAppData()
  const [selectedId, setSelectedId] = useState(null);

  // Polling centralizado en el contexto; aquí solo transformamos para mostrar
  const mappedRuns = useMemo(() => {
    return (dagRuns || []).map((r) => {
      const state = (r.state || '').toLowerCase()
      const estado = state === 'success' ? 'Éxito' : (state === 'running' || state === 'queued') ? 'En curso' : 'Error'
      return {
        id: r.dag_run_id,
        inicio: r.start_date ? new Date(r.start_date).toLocaleString() : '---',
        fin: r.end_date ? new Date(r.end_date).toLocaleString() : null,
        tabla: r.dag_id || DAG_ID,
        estado,
        duracion: null,
        logs: true,
      }
    })
  }, [dagRuns])

  const rows = (mappedRuns && mappedRuns.length > 0) ? mappedRuns : (jobs || [])
  const jobSeleccionado = useMemo(() => {
    if (!rows || rows.length === 0) return null
    return rows.find(r => r.id === selectedId) || rows[0]
  }, [rows, selectedId])

  const [logsText, setLogsText] = useState('')
  const [loadingLogs, setLoadingLogs] = useState(false)

  async function viewLogs(runId){
    if (!runId) return
    setSelectedId(runId)
    try{
      setLoadingLogs(true)
      setLogsText('')
      const res = await fetch(`${API_BASE}/airflow/dag-run-logs?dag_id=${encodeURIComponent(DAG_ID)}&dag_run_id=${encodeURIComponent(runId)}`)
      if (res.ok){
        const data = await res.json()
        setLogsText(data.content || 'Logs vacíos.')
      } else {
        setLogsText('No fue posible obtener los logs.')
      }
    } catch {
      setLogsText('Error al obtener logs.')
    } finally {
      setLoadingLogs(false)
    }
  }

  useEffect(() => {
    let cancelled = false
    async function loadLogs() {
      if (!selectedId) return
      try {
        setLoadingLogs(true)
        const res = await fetch(`${API_BASE}/airflow/dag-run-logs?dag_id=${encodeURIComponent(DAG_ID)}&dag_run_id=${encodeURIComponent(selectedId)}`)
        if (res.ok) {
          const data = await res.json()
          if (!cancelled) setLogsText(data.content || 'Logs vacíos.')
        } else if (!cancelled) {
          setLogsText('No fue posible obtener los logs.')
        }
      } catch {
        if (!cancelled) setLogsText('Error al obtener logs.')
      } finally {
        if (!cancelled) setLoadingLogs(false)
      }
    }
    loadLogs()
    return () => { cancelled = true }
  }, [selectedId])

  return (
    <>
      {/* Inject styles */}
      <style>{styles}</style>
      
      <div className="content">
        <h2>Monitor de Tareas</h2>

        <section className="panel">
          <h3>Tareas Activas</h3>
          <div className="monitor-layout">
            <div className="card">
              <div className="card-title">Lista de Jobs</div>
              {(!rows || rows.length === 0) && <div style={{padding:'8px 0', color:'var(--text-2)'}}>Aún no hay ejecuciones.</div>}
              <table className="table">
                <thead>
                  <tr>
                    <th>ID del job</th>
                    <th>Fecha/hora inicio</th>
                    <th>Fecha/hora fin</th>
                    <th>Tabla replicada</th>
                    <th>Estado</th>
                    <th>Duración</th>
                    <th>Logs</th>
                  </tr>
                </thead>
                <tbody>
                  {(rows || []).map((r) => (
                    <tr key={r.id} onClick={() => viewLogs(r.id)} style={{cursor:'pointer', background: selectedId===r.id? 'rgba(96,165,250,.08)': 'transparent'}}>
                      <td>{r.id}</td>
                      <td>{r.inicio}</td>
                      <td>{r.fin || "---"}</td>
                      <td>{r.tabla}</td>
                      <td><StatusBadge estado={r.estado} /></td>
                      <td>{r.duracion || "---"}</td>
                      <td>{r.logs ? <a href="#" onClick={(e)=>{e.preventDefault(); viewLogs(r.id)}}>Ver logs</a> : "---"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            <div className="details-section">
              <div className="card">
                <div className="card-title">Detalles del Job</div>
                <div className="details">
                  {jobSeleccionado ? (
                    <>
                      <div className="pill">ID: {jobSeleccionado?.id}</div>
                      <div className="pill">Tabla: {jobSeleccionado?.tabla}</div>
                      <div className="pill">Estado: <StatusBadge estado={jobSeleccionado?.estado} /></div>
                    </>
                  ) : (
                    <div className="pill">No hay información disponible</div>
                  )}
                </div>
              </div>
              
              <div className="card">
                <div className="card-title">Logs</div>
                <div className="logs">
                  {loadingLogs ? 'Cargando logs…' : (logsText || 'No hay logs disponibles')}
                </div>
              </div>
            </div>
          </div>
        </section>
      </div>
    </>
  );
}