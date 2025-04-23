import subprocess
import asyncio
from typing import Dict, Any

class ReplicateService:
    async def replicate(
        self,
        source_uri: str,
        dest_uri: str,
        source_table: str,
        dest_table: str,
        schema_naming: str = "direct"
    ) -> Dict[str, Any]:
        """
        Ejecuta el comando de ingest para una tabla específica de forma asíncrona.
        
        Args:
            source_uri: URI de conexión origen
            dest_uri: URI de conexión destino
            source_table: Nombre de la tabla origen
            dest_table: Nombre de la tabla destino
            schema_naming: Estrategia de nombrado de esquema
            
        Returns:
            Dict[str, Any]: Resultado de la operación
        """
        try:
            # Construir el comando
            cmd = [
                "ingestr", "ingest",
                "--source-uri", source_uri,
                "--dest-uri", dest_uri,
                "--dest-table", dest_table,
                "--source-table", f"query:select * from {source_table}",
                "--schema-naming", schema_naming
            ]
            
            # Ejecutar el comando de forma asíncrona
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            
            stdout, stderr = await process.communicate()
            
            if process.returncode == 0:
                return {
                    "success": True,
                    "message": "✅ Replicación exitosa",
                    "details": stdout.decode() if stdout else None
                }
            else:
                return {
                    "success": False,
                    "message": f"❌ Error en la replicación: {stderr.decode() if stderr else 'Error desconocido'}",
                    "details": stderr.decode() if stderr else None
                }
                
        except Exception as e:
            return {
                "success": False,
                "message": f"❌ Error inesperado: {str(e)}",
                "details": None
            } 