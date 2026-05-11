"""
PI Data Engineer Challenge 2026
Módulo: Descarga del archivo CSV desde Azure Blob Storage
Diseñado para ser idempotente y manejar cambios semanales en el origen.
"""

import os
import logging
import hashlib
from datetime import datetime
from pathlib import Path
from typing import Optional

import requests

logger = logging.getLogger(__name__)

# URL firmada del CSV (Azure Blob Storage SAS)
CSV_URL = (
    "https://storagechallengede.blob.core.windows.net/challenge/nuevas_filas%201.csv"
    "?sp=r&st=2026-02-04T14:26:43Z&se=2026-12-31T22:41:43Z&sv=2024-11-04"
    "&sr=b&sig=9%2Fnsh4qSw6E6fDkdEx8QLBH7kKlC4szAv2Z%2F%2BmLLF4A%3D"
)

GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "pi-challenge-etl-data")
GCS_RAW_PREFIX  = "raw/unificado/"


def download_csv(
    url: str = CSV_URL,
    local_path: Optional[str] = None,
    timeout: int = 120,
) -> str:
    """
    Descarga el CSV desde la URL y lo guarda localmente.
    Retorna la ruta local del archivo descargado.
    """
    if local_path is None:
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        local_path = f"/tmp/nuevas_filas_{ts}.csv"

    logger.info(f"Descargando CSV desde: {url[:80]}...")
    resp = requests.get(url, timeout=timeout, stream=True)
    resp.raise_for_status()

    total_bytes = 0
    with open(local_path, "wb") as f:
        for chunk in resp.iter_content(chunk_size=8192):
            f.write(chunk)
            total_bytes += len(chunk)

    logger.info(f"CSV descargado: {local_path} ({total_bytes / 1024:.1f} KB)")
    return local_path


def compute_md5(file_path: str) -> str:
    """Calcula el MD5 del archivo para detectar cambios entre semanas."""
    h = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


def upload_to_gcs(
    local_path: str,
    bucket_name: str = GCS_BUCKET_NAME,
    prefix: str = GCS_RAW_PREFIX,
) -> str:
    """
    Sube el CSV a GCP Cloud Storage con partición por fecha.
    Retorna el URI gs:// del archivo subido.
    Sirve como zona de aterrizaje (landing zone) para Databricks.
    """
    from google.cloud import storage as gcs  # import lazy
    ts     = datetime.utcnow().strftime("%Y/%m/%d")
    fname  = Path(local_path).name
    gcs_path = f"{prefix}{ts}/{fname}"

    client = gcs.Client()
    bucket = client.bucket(bucket_name)
    blob   = bucket.blob(gcs_path)

    blob.upload_from_filename(local_path, content_type="text/csv")

    uri = f"gs://{bucket_name}/{gcs_path}"
    logger.info(f"CSV subido a GCS: {uri}")
    return uri


def download_and_stage(url: str = CSV_URL) -> dict:
    """
    Función principal: descarga el CSV y lo sube a GCS.
    Retorna metadatos del proceso.
    """
    start = datetime.utcnow()

    local_path = download_csv(url)
    md5        = compute_md5(local_path)
    gcs_uri    = upload_to_gcs(local_path)

    return {
        "local_path": local_path,
        "gcs_uri":    gcs_uri,
        "md5":        md5,
        "downloaded_at": start.isoformat(),
        "size_bytes": Path(local_path).stat().st_size,
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    result = download_and_stage()
    print(result)
