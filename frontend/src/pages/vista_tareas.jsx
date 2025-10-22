import React, { useMemo, useState } from "react";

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

  .app{ display:grid; grid-template-columns: 260px 1fr; grid-template-rows: 64px 1fr; height:100vh; }
  .header{ grid-column: 1 / -1; display:flex; align-items:center; justify-content:space-between; padding:0 20px; border-bottom:1px solid var(--muted); background:linear-gradient(180deg, rgba(17,24,39,0.9), rgba(17,24,39,0.6)); backdrop-filter: blur(6px); position:sticky; top:0; z-index:5; }
  .brand{ display:flex; align-items:center; gap:12px; font-weight:800; letter-spacing:.5px; }
  .brand-badge{ width:12px; height:12px; border-radius:4px; background:var(--brand-strong); box-shadow:0 0 0 4px rgba(59,130,246,.2); }
  .brand h1{ margin:0; font-size:18px; }
  .header-title{ opacity:.85; font-weight:600; }

  .sidebar{ grid-row: 2 / -1; padding:16px; border-right:1px solid var(--muted); background:var(--surface-2); }
  .menu{ display:flex; flex-direction:column; gap:10px; margin-top:8px; }
  .menu-btn{ width:100%; text-align:left; background:transparent; color:var(--text-1); border:1px solid var(--muted); padding:12px 14px; border-radius:12px; cursor:pointer; transition: all .18s ease; font-weight:600; }
  .menu-btn:hover{ border-color:var(--brand); box-shadow:0 0 0 4px rgba(96,165,250,0.12) inset; }
  .menu-btn.active{ background: linear-gradient(180deg, rgba(59,130,246,.18), rgba(59,130,246,.06)); border-color: var(--brand-strong); }

  .content{ padding:22px; overflow:auto; }

  /* ======= Tarjetas y contenedores ======= */
  .card{ background:var(--surface); border:1px solid var(--muted); border-radius:var(--radius); padding:18px; }
  .card + .card{ margin-top:18px; }
  .card-title{ margin:0 0 12px 0; font-size:20px; font-weight:800; }
  .muted{ color:var(--text-2); }

  /* ======= Grid del formulario de réplica ======= */
  .replica-grid{ display:grid; grid-template-columns: repeat(3, 1fr); gap:16px; }
  .field{ display:flex; flex-direction:column; gap:6px; }
  .label{ font-weight:600; color:var(--text-2); }
  .input{ padding:12px 12px; border-radius:12px; background:#0b1220; color:var(--text-1); border:1px solid var(--muted); outline: none; }
  .input:focus{ border-color:var(--focus); box-shadow: 0 0 0 4px rgba(125,211,252,0.15); }

  .actions{ display:flex; gap:12px; align-items:center; margin-top:6px; }
  .btn{ appearance:none; border:none; cursor:pointer; padding:12px 16px; border-radius:12px; font-weight:700; letter-spacing:.2px; }
  .btn-primary{ background:linear-gradient(180deg, var(--brand-strong), #2563eb); color:white; box-shadow: 0 8px 24px rgba(37,99,235,.35); }
  .btn-primary:hover{ filter:brightness(1.08); }
  .btn-outline{ background:transparent; color:var(--text-1); border:1px solid var(--muted); }
  .btn-outline:hover{ border-color:var(--brand); }

  /* ======= Vista de Tareas (Job Monitor) ======= */
  .monitor-layout{ display:grid; grid-template-columns: 1.2fr .8fr; gap:18px; }

  .table{ width:100%; border-collapse:separate; border-spacing:0; overflow:hidden; border:1px solid var(--muted); border-radius:var(--radius-sm); }
  .table thead th{ background:#0d1628; text-align:left; font-weight:800; font-size:12px; letter-spacing:.3px; padding:12px 12px; color:var(--text-2); border-bottom:1px solid var(--muted); }
  .table tbody td{ padding:12px; border-bottom:1px solid var(--muted); }
  .table tbody tr:hover{ background:rgba(59,130,246,.06); }
  .status{ font-weight:800; }
  .status.ok{ color:var(--ok); }
  .status.running{ color:var(--warn); }
  .status.fail{ color:var(--danger); }

  .logs{ min-height:220px; display:flex; align-items:center; justify-content:center; color:var(--text-2); border:1px dashed var(--muted); border-radius:var(--radius-sm); }

  .details{ display:grid; gap:10px; }
  .pill{ padding:10px 12px; border:1px solid var(--muted); border-radius:10px; background:#0b1220; }

  /* ======= Utilidades ======= */
  .spacer{ height:8px; }

  /* ======= Responsivo ======= */
  @media (max-width: 1100px){
    .replica-grid{ grid-template-columns: 1fr 1fr; }
    .monitor-layout{ grid-template-columns: 1fr; }
  }
  @media (max-width: 860px){
    .app{ grid-template-columns: 1fr; grid-template-rows: 64px auto auto; }
    .sidebar{ grid-column: 1 / -1; border-right:none; border-bottom:1px solid var(--muted); position:sticky; top:64px; z-index:4; }
  }
`;

function Field({ label, placeholder, value, onChange, hint }){
  return (
    <div className="field">
      <label className="label">{label}</label>
      <input
        className="input"
        placeholder={placeholder}
        value={value}
        onChange={(e) => onChange?.(e.target.value)}
      />
      {hint ? <small className="muted">{hint}</small> : null}
    </div>
  );
}

function PanelControlManual(){
  const [form, setForm] = useState({
    proyecto: "mi-proyecto",
    dataset: "mi_dataset",
    tabla: "mi_tabla",
    servidor: "MI_SQL_SERVER",
    bd: "MiBase",
    destino: "dbo.mi_tabla_destino",
  });

  const set = (k) => (v) => setForm((s) => ({ ...s, [k]: v }));

  const resumen = useMemo(() => {
    const lleno = Object.values(form).every((v) => String(v || "").trim().length > 0);
    return lleno
      ? `Replicará ${form.proyecto}.${form.dataset}.${form.tabla} → ${form.servidor}.${form.bd}.${form.destino}`
      : "Completa el formulario y ejecuta la réplica.";
  }, [form]);

  const ejecutarReplica = () => {
    alert(
      `Ejecutando réplica:\n${form.proyecto}.${form.dataset}.${form.tabla} \n→ ${form.servidor}.${form.bd}.${form.destino}`
    );
  };

  return (
    <div className="content">
      <div className="card">
        <h2 className="card-title">Replicar</h2>
        <div className="replica-grid">
          <Field label="Proyecto (BigQuery)" placeholder="mi-proyecto" value={form.proyecto} onChange={set("proyecto")} />
          <Field label="Dataset (BigQuery)" placeholder="mi_dataset" value={form.dataset} onChange={set("dataset")} />
          <Field label="Tabla (BigQuery)" placeholder="mi_tabla" value={form.tabla} onChange={set("tabla")} />
          <Field label="Servidor (SQL Server)" placeholder="MI_SQL_SERVER" value={form.servidor} onChange={set("servidor")} />
          <Field label="Base de datos (SQL Server)" placeholder="MiBase" value={form.bd} onChange={set("bd")} />
          <Field label="Tabla destino (esquema.tabla)" placeholder="dbo.mi_tabla_destino" value={form.destino} onChange={set("destino")} />
        </div>
        <div className="actions" style={{marginTop: 16}}>
          <button className="btn btn-primary" onClick={ejecutarReplica}>Ejecutar Réplica</button>
          <button className="btn btn-outline" onClick={() => setForm({ proyecto:"", dataset:"", tabla:"", servidor:"", bd:"", destino:"" })}>Limpiar</button>
        </div>
      </div>

      <div className="card">
        <h2 className="card-title">Resumen</h2>
        <div className="muted">{resumen}</div>
      </div>
    </div>
  );
}

function VistaTareas(){
  const [selectedId, setSelectedId] = useState(null);
  const rows = [
    { id: 23, inicio: "14-10-2025 14:00", fin: "14-10-2025 14:25", tabla: "clientes", estado: "Éxito", duracion: "00:25:00", logs: true },
    { id: 41, inicio: "17-10-2025 21:00", fin: null, tabla: "servicios", estado: "En curso", duracion: null, logs: false },
  ];

  const estadoClass = (estado) => {
    if (/éxito|exito/i.test(estado)) return "status ok";
    if (/curso|running|progreso/i.test(estado)) return "status running";
    return "status fail";
  };

  const rowSel = rows.find(r => r.id === selectedId) || rows[0];

  return (
    <div className="content">
      <div className="card">
        <h2 className="card-title">Tareas</h2>
        <div className="monitor-layout">
          <div>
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
                {rows.map((r) => (
                  <tr key={r.id} onClick={() => setSelectedId(r.id)} style={{cursor:'pointer', background: selectedId===r.id? 'rgba(96,165,250,.08)': 'transparent'}}>
                    <td>{r.id}</td>
                    <td>{r.inicio}</td>
                    <td>{r.fin || "---"}</td>
                    <td>{r.tabla}</td>
                    <td><span className={estadoClass(r.estado)}>{r.estado}</span></td>
                    <td>{r.duracion || "---"}</td>
                    <td>{r.logs ? <a href="#" onClick={(e)=>{e.preventDefault(); alert('Abrir logs del job '+r.id)}}>Enlace a Logs</a> : "---"}</td>
                  </tr>
                ))}
              </tbody>
            </table>

            <div className="spacer" />
            <div className="card">
              <h3 className="card-title" style={{fontSize:16, marginBottom:8}}>Logs</h3>
              <div className="logs">Listado de Logs del Job seleccionado</div>
            </div>
          </div>

          <div className="card">
            <h3 className="card-title" style={{fontSize:18}}>Detalles</h3>
            <div className="details">
              <div className="pill">Campos replicados</div>
              <div className="pill">Tamaño de la tabla</div>
              <div className="pill">Errores detectados</div>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}

function DashboardGeneral(){
  return (
    <div className="content">
      <div className="card">
        <h2 className="card-title">Dashboards General</h2>
        <p className="muted">Aquí puedes integrar tarjetas de métricas, gráficas y KPIs de tu microservicio (ej. réplicas por día, porcentaje de éxito, tablas más replicadas, etc.).</p>
      </div>
    </div>
  );
}

export default function SEAMSAConsole(){
  const [active, setActive] = useState("control");

  const title = active === "control" ? "Panel de control manual" : active === "tareas" ? "Vista de tareas" : "Dashboards General";

  return (
    <div className="app">
      {/* Inyección de estilos locales */}
      <style>{styles}</style>

      {/* Header */}
      <header className="header">
        <div className="brand">
          <span className="brand-badge" />
          <h1>SEAMSA</h1>
        </div>
        <div className="header-title">{title}</div>
      </header>

      {/* Sidebar */}
      <aside className="sidebar">
        <div className="menu">
          <button className={`menu-btn ${active === "control" ? "active" : ""}`} onClick={() => setActive("control")}>Panel de control manual</button>
          <button className={`menu-btn ${active === "tareas" ? "active" : ""}`} onClick={() => setActive("tareas")}>Vista de tareas</button>
          <button className={`menu-btn ${active === "dash" ? "active" : ""}`} onClick={() => setActive("dash")}>Dashboards General</button>
        </div>
      </aside>

      {/* Content Switcher */}
      {active === "control" && <PanelControlManual />}
      {active === "tareas" && <VistaTareas />}
      {active === "dash" && <DashboardGeneral />}
    </div>
  );
}
