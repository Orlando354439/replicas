"""
Script para verificar la conexión a SQL Server usando el controlador ODBC 17
"""
from utils.sql_connector import SQLServerConnector

def test_connection():
    """Prueba la conexión a SQL Server"""
    try:
        # Crear una instancia del conector
        sql = SQLServerConnector()
        
        # Intentar conectar
        with sql.connect() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT @@VERSION")
            row = cursor.fetchone()
            
            # Mostrar la versión del servidor
            print("¡Conexión exitosa!")
            print(f"Versión del servidor: {row[0]}")
            
            # Listar los controladores ODBC disponibles
            print("\nControladores ODBC disponibles:")
            for driver in conn.getinfo(0):
                print(f"  - {driver}")
            
            return True
            
    except Exception as e:
        print(f"Error de conexión: {str(e)}")
        return False

if __name__ == "__main__":
    test_connection() 