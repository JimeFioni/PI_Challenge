"""
PI Challenge 2026 — Sync SQL Server → BigQuery
================================================
Exporta dbo.Unificado y dbo.ETL_Logs al dataset BigQuery
para visualización en Looker Studio.

Uso:
    python gcp/bigquery_sync.py                      # sincroniza todo
    python gcp/bigquery_sync.py --table unificado    # solo Unificado
    python gcp/bigquery_sync.py --table logs         # solo ETL_Logs

Variables de entorno (o .env):
    SQL_SERVER_HOST, SQL_SERVER_PORT, SQL_SERVER_USER,
    SQL_SERVER_PASS, SQL_SERVER_DB
    GCP_PROJECT_ID, GCP_BQ_DATASET
    GOOGLE_APPLICATION_CREDENTIALS   # path al service account JSON
"""

import os
import sys
import argparse
import logging
from datetime import datetime, timezone
from decimal import Decimal

import pymssql
from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "pi-challenge-2026")
DATASET_ID = os.environ.get("GCP_BQ_DATASET", "etl_pipeline")

# Schemas BigQuery para cada tabla
SCHEMAS = {
    "unificado": [
        bigquery.SchemaField("ID",          "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("MUESTRA",     "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("RESULTADO",   "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("FECHA_COPIA", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("sync_ts",     "TIMESTAMP", mode="REQUIRED",
                             description="Timestamp de sincronización"),
    ],
    "etl_logs": [
        bigquery.SchemaField("log_id",                   "INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("fecha_ejecucion",          "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("duracion_segundos",        "FLOAT",     mode="NULLABLE"),
        bigquery.SchemaField("filas_leidas",             "INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("filas_insertadas",         "INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("filas_actualizadas",       "INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("filas_duplicadas_omitidas","INTEGER",   mode="NULLABLE"),
        bigquery.SchemaField("estado",                   "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("mensaje",                  "STRING",    mode="NULLABLE"),
        bigquery.SchemaField("sync_ts",                  "TIMESTAMP", mode="REQUIRED",
                             description="Timestamp de sincronización"),
    ],
}

# Consultas SQL Server
QUERIES = {
    "unificado": "SELECT ID, MUESTRA, RESULTADO, FECHA_COPIA FROM dbo.Unificado",
    "etl_logs": (
        "SELECT log_id, fecha_ejecucion, duracion_segundos, "
        "filas_leidas, filas_insertadas, filas_actualizadas, "
        "filas_duplicadas_omitidas, estado, mensaje "
        "FROM dbo.ETL_Logs"
    ),
}


# ── SQL Server ──────────────────────────────────────────────────────────────
def _sql_connect() -> pymssql.Connection:
    return pymssql.connect(
        host=os.environ.get("SQL_SERVER_HOST", "127.0.0.1"),
        port=int(os.environ.get("SQL_SERVER_PORT", "1433")),
        user=os.environ.get("SQL_SERVER_USER", "sa"),
        password=os.environ.get("SQL_SERVER_PASS", "P@ssword2026!"),
        database=os.environ.get("SQL_SERVER_DB", "Testing_ETL"),
        tds_version="7.4",
        login_timeout=15,
    )


def _fetch_table(table_key: str) -> list[dict]:
    """Lee una tabla de SQL Server y devuelve lista de dicts."""
    query = QUERIES[table_key]
    log.info("Leyendo SQL Server: %s", query[:80])
    conn = _sql_connect()
    try:
        cursor = conn.cursor(as_dict=True)
        cursor.execute(query)
        rows = cursor.fetchall()
        log.info("  → %d filas leídas", len(rows))
        return rows
    finally:
        conn.close()


# ── BigQuery helpers ────────────────────────────────────────────────────────
def _ensure_dataset(client: bigquery.Client) -> None:
    """Crea el dataset si no existe."""
    dataset_ref = client.dataset(DATASET_ID)
    try:
        client.get_dataset(dataset_ref)
        log.info("Dataset '%s' ya existe", DATASET_ID)
    except NotFound:
        dataset = bigquery.Dataset(f"{PROJECT_ID}.{DATASET_ID}")
        dataset.location = "US"
        dataset.description = "PI Challenge 2026 — datos del pipeline ETL"
        client.create_dataset(dataset)
        log.info("Dataset '%s' creado", DATASET_ID)


def _ensure_table(client: bigquery.Client, table_key: str) -> bigquery.Table:
    """Crea la tabla BQ si no existe (con partición por fecha)."""
    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_key}"
    schema = SCHEMAS[table_key]

    try:
        table = client.get_table(table_id)
        log.info("Tabla '%s' ya existe", table_id)
        return table
    except NotFound:
        table = bigquery.Table(table_id, schema=schema)
        # Particionar por sync_ts para consultas eficientes en Looker
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="sync_ts",
        )
        table.description = f"PI Challenge 2026 — {table_key}"
        table = client.create_table(table)
        log.info("Tabla '%s' creada con partición diaria", table_id)
        return table


def _upload_rows(
    client: bigquery.Client,
    table_key: str,
    rows: list[dict],
    replace: bool = True,
) -> None:
    """Sube filas a BigQuery (WRITE_TRUNCATE por defecto)."""
    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_key}"
    sync_ts = datetime.now(timezone.utc).isoformat()

    # Agregar timestamp de sincronización
    for row in rows:
        row["sync_ts"] = sync_ts
        # Convertir datetimes y Decimals a tipos serializables en JSON
        for k, v in row.items():
            if hasattr(v, "isoformat"):
                row[k] = v.isoformat()
            elif isinstance(v, Decimal):
                row[k] = float(v)

    job_config = bigquery.LoadJobConfig(
        schema=SCHEMAS[table_key],
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE if replace
            else bigquery.WriteDisposition.WRITE_APPEND
        ),
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    log.info("Subiendo %d filas a '%s' (mode=%s)...",
             len(rows), table_id, "TRUNCATE" if replace else "APPEND")

    job = client.load_table_from_json(rows, table_id, job_config=job_config)
    job.result()  # esperar

    result_table = client.get_table(table_id)
    log.info("  → %d filas en BigQuery ahora", result_table.num_rows)


# ── Main ────────────────────────────────────────────────────────────────────
def sync_table(client: bigquery.Client, table_key: str) -> None:
    rows = _fetch_table(table_key)
    if not rows:
        log.warning("Sin filas para '%s', saltando.", table_key)
        return
    _ensure_table(client, table_key)
    _upload_rows(client, table_key, rows, replace=True)
    log.info("✓ '%s' sincronizado correctamente", table_key)


def main(tables: list[str]) -> None:
    creds_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if creds_path:
        log.info("Usando credenciales: %s", creds_path)

    client = bigquery.Client(project=PROJECT_ID)
    _ensure_dataset(client)

    for table_key in tables:
        log.info("── Sincronizando: %s ──", table_key)
        sync_table(client, table_key)

    log.info("✅ Sincronización completa. Abrí Looker Studio y conectá el dataset:")
    log.info("   Proyecto: %s | Dataset: %s", PROJECT_ID, DATASET_ID)
    log.info("   URL: https://lookerstudio.google.com/")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Sincroniza SQL Server → BigQuery para Looker Studio"
    )
    parser.add_argument(
        "--table",
        choices=["unificado", "etl_logs", "all"],
        default="all",
        help="Tabla a sincronizar (default: all)",
    )
    args = parser.parse_args()

    if args.table == "all":
        tables_to_sync = ["unificado", "etl_logs"]
    else:
        tables_to_sync = [args.table]

    main(tables_to_sync)
