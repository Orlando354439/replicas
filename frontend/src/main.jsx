import React from 'react'
import { createRoot } from 'react-dom/client'
import App from './pages/App.jsx'
import './styles.css'
import SEAMSAConsole from './pages/vista_tareas.jsx'

const root = createRoot(document.getElementById('root'))
root.render(<App />)

root.render(<SEAMSAConsole/>);
