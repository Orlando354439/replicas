import React from 'react'

export default class ErrorBoundary extends React.Component {
  constructor(props) {
    super(props)
    this.state = { hasError: false, error: null }
  }

  static getDerivedStateFromError(error) {
    return { hasError: true, error }
  }

  componentDidCatch(error, info) {
    // En producción podrías enviar esto a un servicio de logs
    console.error('ErrorBoundary atrapó un error:', error, info)
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="content">
          <div className="error">
            Ocurrió un error al renderizar esta vista. Revisa la consola del navegador.
            <div style={{marginTop: 8, fontSize: 12, opacity: .8}}>
              {String(this.state.error)}
            </div>
          </div>
        </div>
      )
    }
    return this.props.children
  }
}