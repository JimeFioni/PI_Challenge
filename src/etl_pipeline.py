"""
PI Data Engineer Challenge 2026
ETL Pipeline Principal — Modo local (sin Spark)
Usado cuando RUN_MODE=local (Docker local, desarrollo)
"""

import os
import csv
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


# ── Configuración DB ─────────────────────────────────────────────────────────
def get_db_connection():
    """
    Retorna conexión a SQL Server usando variables de entorno.
    Usa driver ODBC 18 disponible en el container.
    """
    import pyodbc  # import lazy para no romper tests unitarios
    server  = os.environ.get("SQL_SERVER_HOST", "localhost")
    port    = os.environ.get("SQL_SERVER_PORT", "1433")
    db      = os.environ.get("SQL_SERVER_DB",   "Testing_ETL")
    user    = os.environ.get("SQL_SERVER_USER",  "sa")
    pwd     = os.environ.get("SQL_SERVER_PASS",  "")

    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={server},{port};"
        f"DATABASE={db};"
        f"UID={user};"
        f"PWD={pwd};"
        f"TrustServerCertificate=yes;"
        f"Encrypt=yes;"
    )
    return pyodbc.connect(conn_str, timeout=30)


# ── Logger en tabla SQL ───────────────────────────────────────────────────────
class DBLogger:
    def __init__(self, conn, proceso: str, archivo: str):
        self.conn    = conn
        self.proceso = proceso
        self.archivo = archivo
        self.log_id: Optional[int] = None
        self.start   = datetime.now(timezone.utc)
        self._init_log()

    def _init_log(self):
        cur = self.conn.cursor()
        cur.execute(
            """
            INSERT INTO dbo.ETL_Logs (proceso, archivo_origen, estado, mensaje)
            OUTPUT INSERTED.log_id
            VALUES (?, ?, 'INICIADO', 'Proceso iniciado desde container Docker')
            """,
            self.proceso, self.archivo
        )
        self.log_id = cur.fetchone()[0]
        self.conn.commit()
        logger.info(f"Log ETL iniciado | log_id={self.log_id}")

    def finalize(self, leidas: int, insertadas: int, actualizadas: int,
                 duplicadas: int, estado: str = "OK", mensaje: str = ""):
        duracion = (datetime.now(timezone.utc) - self.start).total_seconds()
        cur      = self.conn.cursor()
        cur.execute(
            """
            UPDATE dbo.ETL_Logs SET
                filas_leidas              = ?,
                filas_insertadas          = ?,
                filas_actualizadas        = ?,
                filas_duplicadas_omitidas = ?,
                estado                    = ?,
                mensaje                   = ?,
                duracion_segundos         = ?
            WHERE log_id = ?
            """,
            leidas, insertadas, actualizadas, duplicadas,
            estado, mensaje, round(duracion, 3), self.log_id
        )
        self.conn.commit()
        logger.info(f"Log ETL cerrado | log_id={self.log_id} | estado={estado} | "
                    f"duración={duracion:.1f}s | insertadas={insertadas} | actualizadas={actualizadas}")


# ── Deduplicación en Python ───────────────────────────────────────────────────
def dedup_rows(rows: list[dict]) -> tuple[list[dict], int]:
    """
    Elimina duplicados del batch CSV (conserva el último por posición).
    Clave: (ID, MUESTRA, RESULTADO)
    Retorna (filas_unicas, cantidad_duplicados_removidos)
    """
    seen    = {}
    for i, row in enumerate(rows):
        key = (row.get("ID"), row.get("MUESTRA"), row.get("RESULTADO"))
        seen[key] = row  # sobreescribe → conserva el último

    unique = list(seen.values())
    dupes  = len(rows) - len(unique)
    return unique, dupes


# ── Exportación a BigQuery (Looker Studio) ───────────────────────────────────
def export_to_bigquery(
    conn,
    project_id: Optional[str] = None,
    dataset_id: str = "etl_pipeline",
) -> dict:
    """
    Exporta dbo.Unificado y dbo.ETL_Logs a BigQuery para Looker Studio.
    Solo se ejecuta si BQ_PROJECT_ID está definido en el entorno.

    - unificado → WRITE_TRUNCATE (snapshot completo actualizado)
    - etl_logs  → WRITE_TRUNCATE (historial completo)

    Variables de entorno:
        BQ_PROJECT_ID  (requerida para activar la exportación)
        BQ_DATASET_ID  (opcional, default: etl_pipeline)
    """
    project_id = project_id or os.environ.get("BQ_PROJECT_ID", "")
    dataset_id = os.environ.get("BQ_DATASET_ID", dataset_id)

    if not project_id:
        logger.info("BQ_PROJECT_ID no definido — exportación a BigQuery omitida")
        return {"bq_export": "skipped"}

    try:
        from google.cloud import bigquery
        import pandas as pd
    except ImportError as e:
        logger.warning(f"Dependencia faltante para BigQuery: {e}")
        return {"bq_export": "skipped", "bq_error": str(e)}

    logger.info(f"Exportando a BigQuery: {project_id}.{dataset_id}")
    client  = bigquery.Client(project=project_id)
    results: dict = {}

    try:
        cur = conn.cursor()

        # 1. dbo.Unificado → snapshot completo
        cur.execute("SELECT ID, MUESTRA, RESULTADO, FECHA_COPIA FROM dbo.Unificado")
        cols_u = [d[0] for d in cur.description]
        df_u   = pd.DataFrame(cur.fetchall(), columns=cols_u)
        df_u["FECHA_COPIA"] = pd.to_datetime(df_u["FECHA_COPIA"], utc=True)

        job = client.load_table_from_dataframe(
            df_u,
            f"{project_id}.{dataset_id}.unificado",
            job_config=bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
            ),
        )
        job.result()  # espera a que termine
        results["bq_unificado_filas"] = len(df_u)
        logger.info(f"BigQuery unificado: {len(df_u)} filas → {project_id}.{dataset_id}.unificado")

        # 2. dbo.ETL_Logs → historial completo
        cur.execute("""
            SELECT
                log_id, proceso, archivo_origen, fecha_ejecucion,
                duracion_segundos, filas_leidas, filas_insertadas,
                filas_actualizadas, filas_duplicadas_omitidas,
                estado, mensaje
            FROM dbo.ETL_Logs
            ORDER BY log_id
        """)
        cols_l = [d[0] for d in cur.description]
        df_l   = pd.DataFrame(cur.fetchall(), columns=cols_l)
        df_l["fecha_ejecucion"] = pd.to_datetime(df_l["fecha_ejecucion"], utc=True)

        job_l = client.load_table_from_dataframe(
            df_l,
            f"{project_id}.{dataset_id}.etl_logs",
            job_config=bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
            ),
        )
        job_l.result()
        results["bq_etl_logs_filas"] = len(df_l)
        logger.info(f"BigQuery etl_logs: {len(df_l)} filas → {project_id}.{dataset_id}.etl_logs")

        return {"bq_export": "ok", **results}

    except Exception as exc:
        logger.error(f"Error en exportación BigQuery: {exc}")
        return {"bq_export": "error", "bq_error": str(exc)}


# ── Pipeline principal ────────────────────────────────────────────────────────
def run_pipeline(csv_path: Optional[str] = None, gcs_uri: Optional[str] = None) -> dict:
    """
    Pipeline local completo.
    Acepta path local o URI de GCS (descarga a /tmp primero).
    """
    fecha_copia = datetime.now(timezone.utc).replace(tzinfo=None)

    # Si viene URI de GCS, descargar a /tmp
    if gcs_uri and not csv_path:
        from google.cloud import storage as gcs_client
        bucket_name = gcs_uri.replace("gs://", "").split("/")[0]
        object_path = "/".join(gcs_uri.replace("gs://", "").split("/")[1:])
        local_path  = f"/tmp/{Path(object_path).name}"
        gcs_client.Client().bucket(bucket_name).blob(object_path).download_to_filename(local_path)
        csv_path = local_path
        logger.info(f"CSV descargado de GCS a: {local_path}")

    if not csv_path:
        raise ValueError("Se requiere csv_path o gcs_uri")

    logger.info(f"Procesando: {csv_path} | FECHA_COPIA={fecha_copia}")

    conn     = get_db_connection()
    db_log   = DBLogger(conn, "local_etl_pipeline", csv_path)

    try:
        # 1. Leer CSV
        with open(csv_path, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            rows   = list(reader)
        logger.info(f"Filas leídas del CSV: {len(rows)}")

        # 2. Deduplicar el batch
        rows_clean, dupes_intra = dedup_rows(rows)
        logger.info(f"Duplicados intra-batch removidos: {dupes_intra}")

        # 3. Cargar en staging table
        cur = conn.cursor()

        # Crear staging si no existe (debe ir ANTES del TRUNCATE)
        cur.execute("""
            IF OBJECT_ID('dbo.Staging_NuevasFilas', 'U') IS NULL
            CREATE TABLE dbo.Staging_NuevasFilas (
                ID        NVARCHAR(100),
                MUESTRA   NVARCHAR(100),
                RESULTADO NVARCHAR(100)
            )
        """)
        conn.commit()

        cur.execute("TRUNCATE TABLE dbo.Staging_NuevasFilas")

        cur.executemany(
            "INSERT INTO dbo.Staging_NuevasFilas (ID, MUESTRA, RESULTADO) VALUES (?,?,?)",
            [(r.get("ID"), r.get("MUESTRA"), r.get("RESULTADO")) for r in rows_clean]
        )
        conn.commit()
        logger.info(f"Staging cargado: {len(rows_clean)} filas")

        # 4. MERGE desde staging a Unificado
        cur.execute("""
            DECLARE @insertadas  INT = 0;
            DECLARE @actualizadas INT = 0;

            MERGE dbo.Unificado AS target
            USING (
                SELECT ID, MUESTRA, RESULTADO
                FROM dbo.Staging_NuevasFilas
            ) AS source
                ON target.ID       = source.ID
               AND target.MUESTRA  = source.MUESTRA
               AND target.RESULTADO= source.RESULTADO
            WHEN MATCHED THEN
                UPDATE SET target.FECHA_COPIA = ?
            WHEN NOT MATCHED BY TARGET THEN
                INSERT (ID, MUESTRA, RESULTADO, FECHA_COPIA)
                VALUES (source.ID, source.MUESTRA, source.RESULTADO, ?);
        """, fecha_copia, fecha_copia)
        conn.commit()

        # Obtener counts del merge
        cur.execute("""
            SELECT
                SUM(CASE WHEN FECHA_COPIA = ? THEN 1 ELSE 0 END) AS afectadas
            FROM dbo.Unificado
            WHERE FECHA_COPIA = ?
        """, fecha_copia, fecha_copia)
        afectadas = cur.fetchone()[0] or 0

        filas_insertadas  = afectadas
        filas_actualizadas = 0  # simplificado

        logger.info(f"MERGE completado | insertadas/actualizadas: {afectadas}")

        db_log.finalize(
            leidas      = len(rows),
            insertadas  = filas_insertadas,
            actualizadas= filas_actualizadas,
            duplicadas  = dupes_intra,
            estado      = "OK",
            mensaje     = f"Pipeline local completado. Fecha copia: {fecha_copia}",
        )

        # Exportar a BigQuery para Looker Studio (solo si BQ_PROJECT_ID está definido)
        bq_result = export_to_bigquery(conn)

        return {
            "status":          "ok",
            "filas_leidas":    len(rows),
            "filas_unicas":    len(rows_clean),
            "filas_afectadas": afectadas,
            "duplicados":      dupes_intra,
            "fecha_copia":     str(fecha_copia),
            **bq_result,
        }

    except Exception as exc:
        db_log.finalize(
            leidas=0, insertadas=0, actualizadas=0, duplicadas=0,
            estado="ERROR", mensaje=str(exc)
        )
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    # Ejecutar pipeline local descargando primero el CSV
    from src.downloader import download_csv, CSV_URL
    csv_path = download_csv(CSV_URL)
    result   = run_pipeline(csv_path=csv_path)
    print(json.dumps(result, indent=2, default=str))
