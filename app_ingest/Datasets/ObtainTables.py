from google.cloud import bigquery
from typing import Dict, List
import os
import csv
import logging

logger = logging.getLogger(__name__)

class Autenticador_Credencial:
    def __init__(self, datos_normalizados: Dict):
        self.datos_normalizados = datos_normalizados
        self.client = None
        # Usar variable de entorno CSV_DIR definida en docker-compose.yml
        
    def BQ_Autenticador(self) -> List[str]:
        """
        Autentica con BigQuery y obtiene las tablas del dataset.
        """
        try:
            # Inicializar el cliente de BigQuery
            self.client = bigquery.Client.from_service_account_json(
                self.datos_normalizados['credentials_path']
            )

            # Obtener las tablas del dataset
            dataset_ref = self.client.dataset(self.datos_normalizados['Dataset'])
            tables = list(self.client.list_tables(dataset_ref))
            
            # Retornar solo los nombres de las tablas
            return [table.table_id for table in tables]

        except Exception as e:
            raise Exception(f"Error al obtener tablas de BigQuery: {str(e)}")
            
    