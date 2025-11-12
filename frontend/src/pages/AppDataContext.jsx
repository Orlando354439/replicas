import React, { createContext, useContext, useMemo, useState, useEffect } from 'react'

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8001'
const DAG_ID = import.meta.env.VITE_AIRFLOW_DAG_ID ?? 'repl_dbo_deathswar'
// Tipos de dato:
// Job: { id, inicio, fin, tabla, estado, duracion, logs, dagName }
// dagStatus: { status: 'running'|'ok'|'error'|'unknown', lastSuccess: string, dagName?: string }

const AppDataContext = createContext(null)

export function AppDataProvider({ children }) {
  const [jobs, setJobs] = useState([])
  const [connections, setConnections] = useState({ bigquery: true, sqlserver: true }) // hardcodeado levantado
  const [dagStatus, setDagStatus] = useState({ status: 'unknown', lastSuccess: 'N/D', dagName: 'N/D' })
  const [dagRuns, setDagRuns] = useState([]) // corridas de Airflow persistentes entre vistas
  
  // Polling centralizado: evita parpadeos al cambiar de vistas
  useEffect(() => {
    let stop = false
    async function tick() {
      try {
        // Estado del DAG
        const res = await fetch(`${API_BASE}/airflow/dag-status?dag_id=${encodeURIComponent(DAG_ID)}`)
        if (res.ok) {
          const data = await res.json()
          if (!stop) setDagStatus({ status: data.status, lastSuccess: data.lastSuccess, dagName: data.dag_id })
        }
        // Historial de corridas
        const res2 = await fetch(`${API_BASE}/airflow/dag-runs?dag_id=${encodeURIComponent(DAG_ID)}&limit=20`)
        if (res2.ok) {
          const data2 = await res2.json()
          // Mantenemos el shape simple que consumen las vistas (si ya viene plano lo dejamos)
          const normalized = (data2.items || []).map((r) => ({
            dag_id: r.dag_id || DAG_ID,
            dag_run_id: r.dag_run_id || r.id || r.run_id,
            state: (r.state || '').toLowerCase(),
            start_date: r.start_date || r.execution_date || null,
            end_date: r.end_date || null,
          }))
          if (!stop && normalized.length > 0) {
            setDagRuns(normalized)
          }
          // Importante: no vaciar dagRuns si viene vacío o falla, así evitamos parpadeo
        }
      } catch (_) {}
      if (!stop) setTimeout(tick, 10000)
    }
    tick()
    return () => { stop = true }
  }, [])

  function addJob(job) {
    setJobs((prev) => {
      const next = [...prev, job]
      // Actualizar estado del DAG basado en el job agregado
      const isSuccess = /éxito|exito|ok/i.test(job.estado)
      const isError = /error|fallo|fail/i.test(job.estado)
      const status = isSuccess ? 'ok' : isError ? 'error' : 'running'
      const lastSuccess = isSuccess ? (job.fin || job.inicio || new Date().toISOString()) : (dagStatus.lastSuccess || 'N/D')
      return next
    })
    // Mantener estado del DAG sincronizado
    const isSuccess = /éxito|exito|ok/i.test(job.estado)
    const isError = /error|fallo|fail/i.test(job.estado)
    setDagStatus((prev) => ({
      status: isSuccess ? 'ok' : isError ? 'error' : 'running',
      lastSuccess: isSuccess ? (job.fin || job.inicio || new Date().toISOString()) : (prev.lastSuccess || 'N/D'),
      dagName: job.dagName || prev.dagName || 'N/D',
    }))
  }

  const value = useMemo(
    () => ({
      jobs,
      addJob,
      connections,
      setConnections,
      dagStatus,
      setDagStatus,
      dagRuns,
      setDagRuns,
    }),
    [jobs, connections, dagStatus, dagRuns]
  )

  return <AppDataContext.Provider value={value}>{children}</AppDataContext.Provider>
}

export function useAppData() {
  const ctx = useContext(AppDataContext)
  if (!ctx) throw new Error('useAppData debe usarse dentro de AppDataProvider')
  return ctx
}
