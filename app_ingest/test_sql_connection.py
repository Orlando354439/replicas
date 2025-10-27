import pyodbc
import sys

def test_connection():
    try:
        # Imprimir drivers disponibles
        print('Drivers SQL disponibles:', [x for x in pyodbc.drivers()])
        
        # Cadena de conexión con parámetros adicionales
        # Lista de servidores para probar
        servers = [
            'DESKTOP-I1BQSGP',  # Nombre original del servidor
            'host.docker.internal',  # Para acceder desde Docker
            'localhost',  # Conexión local
            '127.0.0.1'  # IP local
        ]
        
        for server in servers:
            try:
                conn_str = (
                    'DRIVER={ODBC Driver 17 for SQL Server};'
                    f'SERVER={server};'
                    'DATABASE=DEVTAB;'
                    'UID=usuario;'
                    'PWD=Piuavanty22;'
                    'TrustServerCertificate=yes;'
                    'Connection Timeout=30;'
                    'Login Timeout=30;'
                    'Encrypt=no'
                )
                print(f'\nProbando conexión con servidor: {server}')
                conn = pyodbc.connect(conn_str)
                print(f'¡Conexión exitosa con {server}!')
                break  # Si la conexión fue exitosa, salimos del bucle
            except pyodbc.Error as e:
                print(f'Error al conectar con {server}:', e)
                continue  # Si falla, probamos con el siguiente servidor
        
        print('\nIntentando conexión...')
        conn = pyodbc.connect(conn_str)
        print('¡Conexión exitosa!')
        
        # Probar la conexión con una consulta simple
        cursor = conn.cursor()
        cursor.execute('SELECT @@VERSION')
        row = cursor.fetchone()
        print('\nVersión de SQL Server:', row[0])
        
        # Probar permisos listando las tablas
        cursor.execute("""
            SELECT TABLE_NAME 
            FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_TYPE = 'BASE TABLE'
        """)
        print('\nTablas disponibles:')
        for table in cursor.fetchall():
            print(f"- {table[0]}")
            
    except pyodbc.Error as e:
        print('\nError de conexión SQL Server:', e)
        print('Código de error:', e.args[0])
        print('Mensaje:', e.args[1] if len(e.args) > 1 else 'No hay mensaje adicional')
    except Exception as e:
        print('\nError general:', str(e))
    finally:
        if 'conn' in locals():
            conn.close()
            print('\nConexión cerrada.')

if __name__ == '__main__':
    print('Iniciando prueba de conexión a SQL Server...\n')
    test_connection()
    
"""
{
  "source_project": "clever-bounty-458818-m1",
  "source_dataset": "DEV",
  "source_table": "dbo_anualCO2",
  "dest_server": "host.docker.internal",
  "dest_database": "DEVTAB",
  "dest_table": "dbo.anualCO2",
  "schema_naming": "direct"
}
"""