import pyodbc
import os
from google.cloud import bigquery
from google.oauth2 import service_account
#from app.Server_Queries import Queries
class Autenticador_Credencial:
    def __init__(self, source: list):
        self.source = source
    
    def BQ_Autenticador(self):

        Login = service_account.Credentials.from_service_account_file(self.source['credentials_path'])
        os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = self.source['credentials_path']
        client = bigquery.Client(credentials=Login)

        #conexion = Queries(self.source)
        #client = conexion.BQ_Query()
        
        # Verificar si se obtuvo un cliente válido o un valor booleano (False)
        if client is False:
            raise Exception("No se pudo establecer conexión con BigQuery. Verifica las credenciales y la configuración.")
            
        tables = client.list_tables(f"{self.source['ProjectId']}.{self.source['Dataset']}")
        
        # Recopilar resultados para retornarlos
        tablas = []
        
        # Iterar sobre las tablas para obtener más información
        for table_ref in tables:
            # Obtener la tabla completa con su esquema
            table = client.get_table(table_ref)
            
            # Obtener información del esquema (columnas)
            schema_info = []
            for field in table.schema:
                schema_info.append({
                    "name": field.name,
                    "type": field.field_type,
                    "mode": field.mode,
                    "description": field.description
                })
            
            # Extraer el prefijo del esquema si existe (en BigQuery es común tener prefijos como "dbo_")
            schema_prefix = "default"
            table_name = table.table_id
            
            # Si el nombre de la tabla contiene un prefijo con guión bajo, extraerlo como esquema
            if "_" in table.table_id:
                parts = table.table_id.split("_", 1)
                schema_prefix = parts[0]
                table_name = parts[1]
            
            # Crear la información de la tabla
            tabla_info = {
                "table_id": table.table_id,
                "schema": schema_prefix,
                "table": table_name,
                "full_id": f"{table.project}.{table.dataset_id}.{table.table_id}",
                "num_rows": table.num_rows,
                "schema_fields": schema_info
            }
            
            print(f"Tabla encontrada: {tabla_info['schema']}.{tabla_info['table']}")
            tablas.append(tabla_info['table_id'])
            
        return tablas
"""
    def SQL_Autenticador(self):
        conn = pyodbc.connect(
            "DRIVER={ODBC Driver 17 for SQL Server};"
            f"SERVER={self.source['Server']};"
            f"DATABASE={self.source['Database']};"
            f"UID={self.source['User']};"
            f"PWD={self.source['Password']}"
        )
        #conexion = Queries(self.source)
        #cursor, conn = conexion.SQL_Query()
        
        # Verificar si se obtuvo un cursor válido o un valor booleano (False)
        if cursor is False or conn is False:
            raise Exception("No se pudo establecer conexión con SQL Server. Verifica las credenciales y la configuración.")
            
        cursor.execute("SELECT s.name as schema_name, t.name as table_name FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id")
        
        # Recopilar resultados para retornarlos
        tablas = []
        for row in cursor:
            print(f"{row.schema_name}.{row.table_name}")
            nombre_tabla = f"{row.schema_name}_{row.table_name}"
            tablas.append(nombre_tabla)
        
        # Cerrar conexión
        cursor.close()
        conn.close()
        
        return tablas
    

"""


if __name__ == "__main__":
    Autenticador = Autenticador_Credencial()
    lista = Autenticador.BQ_Autenticador()
    for row in lista:
        print(row) 
