import React, { useState } from 'react'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8001'

function StatusBadge({ estado }) {
  const variant = /éxito|exito/i.test(estado) ? 'ok' 
                : /curso|running|progreso/i.test(estado) ? 'running'
                : 'fail'
  return <span className={`status ${variant}`}>{estado}</span>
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

  .table{ 
    width:100%; 
    border-collapse:separate; 
    border-spacing:0; 
    overflow:hidden; 
    border:1px solid var(--muted); 
    border-radius:var(--radius-sm); 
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
  }
  .table tbody td{ 
    padding:12px; 
    border-bottom:1px solid var(--muted); 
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
    display:flex; 
    align-items:center; 
    justify-content:center; 
    color:var(--text-2); 
    border:1px dashed var(--muted); 
    border-radius:var(--radius-sm); 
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
  }

  /* ======= Responsivo ======= */
  @media (max-width: 1100px){
    .monitor-layout{ grid-template-columns: 1fr; }
  }
`

export default function VistaTareas(){
  const [selectedId, setSelectedId] = useState(null);
  const [jobs, setJobs] = useState([
    { id: 23, inicio: "14-10-2025 14:00", fin: "14-10-2025 14:25", tabla: "clientes", estado: "Éxito", duracion: "00:25:00", logs: true },
    { id: 41, inicio: "17-10-2025 21:00", fin: null, tabla: "servicios", estado: "En curso", duracion: null, logs: false },
  ]);

  const jobSeleccionado = jobs.find(r => r.id === selectedId) || jobs[0];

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
                  {jobs.map((r) => (
                    <tr key={r.id} onClick={() => setSelectedId(r.id)} style={{cursor:'pointer', background: selectedId===r.id? 'rgba(96,165,250,.08)': 'transparent'}}>
                      <td>{r.id}</td>
                      <td>{r.inicio}</td>
                      <td>{r.fin || "---"}</td>
                      <td>{r.tabla}</td>
                      <td><StatusBadge estado={r.estado} /></td>
                      <td>{r.duracion || "---"}</td>
                      <td>{r.logs ? <a href="#" onClick={(e)=>{e.preventDefault(); alert('Abrir logs del job '+r.id)}}>Enlace a Logs</a> : "---"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            <div className="details-section">
              <div className="card">
                <div className="card-title">Detalles del Job</div>
                <div className="details">
                  <div className="pill">ID: {jobSeleccionado?.id}</div>
                  <div className="pill">Tabla: {jobSeleccionado?.tabla}</div>
                  <div className="pill">Estado: <StatusBadge estado={jobSeleccionado?.estado} /></div>
                </div>
              </div>
              
              <div className="card">
                <div className="card-title">Logs</div>
                <div className="logs">
                  {jobSeleccionado?.logs ? 'Ver logs del job seleccionado' : 'No hay logs disponibles'}
                </div>
              </div>
            </div>
          </div>
        </section>
      </div>
    </>
  );
}