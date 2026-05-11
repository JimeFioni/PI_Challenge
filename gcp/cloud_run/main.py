"""
PI Data Engineer Challenge 2026
Cloud Run Service — Orquestador del pipeline ETL
Este servicio recibe el trigger del Cloud Scheduler y:
  1. Descarga el CSV desde Azure Blob Storage
  2. Lo sube a GCS (landing zone)
  3. Dispara el job de Databricks vía API
  4. Monitorea la ejecución y guarda el resultado
"""

import os
import json
import logging
import time
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler

import requests
from google.cloud import storage as gcs

# ── Configuración ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("pi-etl-orchestrator")

CSV_URL = (
    "https://storagechallengede.blob.core.windows.net/challenge/nuevas_filas%201.csv"
    "?sp=r&st=2026-02-04T14:26:43Z&se=2026-12-31T22:41:43Z&sv=2024-11-04"
    "&sr=b&sig=9%2Fnsh4qSw6E6fDkdEx8QLBH7kKlC4szAv2Z%2F%2BmLLF4A%3D"
)

GCS_BUCKET_NAME   = os.environ["GCS_BUCKET_NAME"]
DATABRICKS_HOST   = os.getenv("DATABRICKS_HOST", "")
DATABRICKS_TOKEN  = os.getenv("DATABRICKS_TOKEN", "")
DATABRICKS_JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")
RUN_MODE          = os.getenv("RUN_MODE", "local")  # local | databricks


# ── Funciones del pipeline ────────────────────────────────────────────────────
def download_csv(url: str, timeout: int = 120) -> tuple[bytes, str]:
    """Descarga el CSV y retorna (contenido, nombre_archivo)."""
    logger.info(f"Descargando CSV desde Azure Blob Storage...")
    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    ts   = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    name = f"nuevas_filas_{ts}.csv"
    logger.info(f"CSV descargado: {len(resp.content)} bytes")
    return resp.content, name


def upload_to_gcs(content: bytes, filename: str) -> str:
    """Sube el CSV a GCS y retorna el URI gs://."""
    client    = gcs.Client()
    bucket    = client.bucket(GCS_BUCKET_NAME)
    date_path = datetime.now(timezone.utc).strftime("%Y/%m/%d")
    gcs_path  = f"raw/unificado/{date_path}/{filename}"
    blob      = bucket.blob(gcs_path)
    blob.upload_from_string(content, content_type="text/csv")
    uri = f"gs://{GCS_BUCKET_NAME}/{gcs_path}"
    logger.info(f"CSV subido a GCS: {uri}")
    return uri


def trigger_databricks_job(gcs_uri: str, run_timestamp: str) -> dict:
    """
    Dispara el job de Databricks via REST API y espera resultado.
    Retorna el resultado del run.
    """
    if not DATABRICKS_HOST or not DATABRICKS_JOB_ID:
        logger.warning("Databricks no configurado, saltando trigger")
        return {"status": "skipped", "reason": "not configured"}

    headers = {
        "Authorization": f"Bearer {DATABRICKS_TOKEN}",
        "Content-Type":  "application/json",
    }

    # Lanzar el job con parámetros
    payload = {
        "job_id": int(DATABRICKS_JOB_ID),
        "notebook_params": {
            "gcs_input_uri": gcs_uri,
            "run_timestamp": run_timestamp,
        },
    }
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/run-now"
    resp = requests.post(url, headers=headers, json=payload, timeout=30)
    resp.raise_for_status()
    run_id = resp.json()["run_id"]
    logger.info(f"Databricks job disparado: run_id={run_id}")

    # Polling del estado (máximo 45 minutos)
    poll_url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get"
    for attempt in range(90):  # 90 * 30s = 45 min
        time.sleep(30)
        status_resp = requests.get(poll_url, headers=headers, params={"run_id": run_id}, timeout=30)
        status_resp.raise_for_status()
        run_data    = status_resp.json()
        life_cycle  = run_data.get("state", {}).get("life_cycle_state", "UNKNOWN")
        result_state= run_data.get("state", {}).get("result_state", "")

        logger.info(f"[attempt {attempt+1}] run_id={run_id} | state={life_cycle} | result={result_state}")

        if life_cycle in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            return {
                "run_id":      run_id,
                "state":       life_cycle,
                "result":      result_state,
                "url":         run_data.get("run_page_url"),
            }

    return {"run_id": run_id, "state": "TIMEOUT", "result": "UNKNOWN"}


def run_local_pipeline(gcs_uri: str) -> dict:
    """Ejecuta el pipeline directamente en el container (modo local/dev)."""
    import sys, importlib
    sys.path.insert(0, "/app")
    # Importar dinámicamente para no requerir Spark en este container
    from src.etl_pipeline import run_pipeline
    return run_pipeline(gcs_uri=gcs_uri)


# ── HTTP Handler para Cloud Run (recibe trigger de Cloud Scheduler) ──────────
class ETLHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        start_ts  = datetime.now(timezone.utc)
        run_ts    = start_ts.isoformat()
        result    = {}
        http_code = 200

        try:
            logger.info(f"=== INICIO ETL PIPELINE | {run_ts} ===")

            # 1. Descargar CSV
            content, filename = download_csv(CSV_URL)

            # 2. Subir a GCS
            gcs_uri = upload_to_gcs(content, filename)

            # 3. Triggerear Databricks o ejecutar local
            if RUN_MODE == "databricks":
                result = trigger_databricks_job(gcs_uri, run_ts)
            else:
                result = run_local_pipeline(gcs_uri)

            result["gcs_uri"]       = gcs_uri
            result["run_timestamp"] = run_ts
            logger.info(f"=== ETL COMPLETADO | resultado: {result} ===")

        except Exception as exc:
            logger.exception(f"ERROR en pipeline ETL: {exc}")
            result    = {"error": str(exc), "run_timestamp": run_ts}
            http_code = 500

        # Respuesta HTTP
        body = json.dumps(result).encode()
        self.send_response(http_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        """Health check endpoint."""
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({"status": "healthy"}).encode())

    def log_message(self, format, *args):
        logger.info(f"HTTP {format % args}")


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    logger.info(f"Iniciando servidor ETL en puerto {port} | RUN_MODE={RUN_MODE}")
    server = HTTPServer(("0.0.0.0", port), ETLHandler)
    server.serve_forever()
