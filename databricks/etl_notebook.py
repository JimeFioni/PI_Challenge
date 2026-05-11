# Databricks notebook source
# PI Data Engineer Challenge 2026
# ============================================================
# ETL Pipeline: CSV → Delta Lake → SQL Server (dbo.Unificado)
# Tecnologías: PySpark, Delta Lake, Databricks, GCP Cloud Storage
# ============================================================

# COMMAND ----------
# MAGIC %md
# MAGIC ## 🚀 PI Data Engineer Challenge — ETL Pipeline
# MAGIC **Flujo:** Azure Blob (CSV) → GCS (Raw) → Databricks Delta Lake → SQL Server
# MAGIC 
# MAGIC | Paso | Descripción |
# MAGIC |------|-------------|
# MAGIC | 1    | Leer CSV desde GCS |
# MAGIC | 2    | Validar y limpiar datos |
# MAGIC | 3    | Deduplicar (conservar último) |
# MAGIC | 4    | Agregar `FECHA_COPIA` |
# MAGIC | 5    | Escribir en Delta Lake (historia completa) |
# MAGIC | 6    | MERGE en SQL Server `dbo.Unificado` |
# MAGIC | 7    | Log de ejecución |

# COMMAND ----------
import os
from datetime import datetime, timezone
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ── Parámetros (se inyectan como widgets en Databricks Jobs) ─────────────────
dbutils.widgets.text("gcs_input_uri",   "", "GCS URI del CSV")
dbutils.widgets.text("run_timestamp",   "", "Timestamp de ejecución (ISO)")
dbutils.widgets.text("jdbc_url",        "", "JDBC URL SQL Server")
dbutils.widgets.text("db_user",         "", "Usuario DB")
dbutils.widgets.text("db_password",     "", "Password DB (use secrets)")
dbutils.widgets.text("delta_table_path","dbfs:/delta/unificado", "Ruta Delta Lake")
dbutils.widgets.text("log_table_path",  "dbfs:/delta/etl_logs",  "Ruta Delta logs")

GCS_INPUT_URI    = dbutils.widgets.get("gcs_input_uri")
RUN_TIMESTAMP    = dbutils.widgets.get("run_timestamp") or datetime.now(timezone.utc).isoformat()
JDBC_URL         = dbutils.widgets.get("jdbc_url")
DB_USER          = dbutils.widgets.get("db_user")
DB_PASSWORD      = dbutils.widgets.get("db_password")
DELTA_TABLE_PATH = dbutils.widgets.get("delta_table_path")
LOG_TABLE_PATH   = dbutils.widgets.get("log_table_path")

FECHA_COPIA = datetime.now(timezone.utc).replace(tzinfo=None)  # UTC sin tz para SQL Server

print(f"RUN_TIMESTAMP : {RUN_TIMESTAMP}")
print(f"GCS_INPUT_URI : {GCS_INPUT_URI}")
print(f"DELTA_TABLE   : {DELTA_TABLE_PATH}")
print(f"FECHA_COPIA   : {FECHA_COPIA}")

# COMMAND ----------
# MAGIC %md ### Paso 1 — Leer CSV desde GCS

# COMMAND ----------
def read_csv_from_gcs(uri: str) -> DataFrame:
    """
    Lee el CSV desde GCP Cloud Storage.
    Databricks accede a GCS mediante el conector GCS/BigQuery
    configurado en el cluster (cuenta de servicio con IAM).
    """
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("encoding", "UTF-8")
        .option("sep", ",")
        .csv(uri)
    )
    print(f"📥 Filas leídas del CSV: {df.count()}")
    df.printSchema()
    return df


df_raw = read_csv_from_gcs(GCS_INPUT_URI)
filas_leidas = df_raw.count()
display(df_raw.limit(5))

# COMMAND ----------
# MAGIC %md ### Paso 2 — Validar y normalizar tipos

# COMMAND ----------
def validate_and_cast(df: DataFrame) -> DataFrame:
    """
    Valida campos obligatorios y normaliza tipos.
    Los registros sin ID/MUESTRA/RESULTADO se rechazan (quarantine).
    """
    df_valid = df.filter(
        F.col("ID").isNotNull() &
        F.col("MUESTRA").isNotNull() &
        F.col("RESULTADO").isNotNull()
    )

    df_rejected = df.filter(
        F.col("ID").isNull() |
        F.col("MUESTRA").isNull() |
        F.col("RESULTADO").isNull()
    )

    if df_rejected.count() > 0:
        print(f"⚠️  Filas rechazadas (campos nulos): {df_rejected.count()}")
        df_rejected.write.mode("append").json(
            f"{DELTA_TABLE_PATH}_quarantine/{RUN_TIMESTAMP[:10]}"
        )

    # Normalizar strings (trim, mayúsculas para consistencia)
    df_clean = (
        df_valid
        .withColumn("ID",        F.trim(F.col("ID").cast("string")))
        .withColumn("MUESTRA",   F.trim(F.col("MUESTRA").cast("string")))
        .withColumn("RESULTADO", F.trim(F.col("RESULTADO").cast("string")))
        # FECHA_COPIA viene vacía en el CSV → se agrega en el siguiente paso
    )

    return df_clean


df_clean = validate_and_cast(df_raw)
print(f"✓ Filas válidas: {df_clean.count()}")

# COMMAND ----------
# MAGIC %md ### Paso 3 — Deduplicar (conservar el ÚLTIMO dentro del CSV nuevo)

# COMMAND ----------
def dedup_within_batch(df: DataFrame) -> DataFrame:
    """
    Si el CSV nuevo ya trae duplicados internos, conservamos solo la
    última ocurrencia por (ID, MUESTRA, RESULTADO) dentro del batch.
    Usamos ROW_NUMBER con ORDER BY posición de fila (monotonically_increasing_id).
    """
    df_with_idx = df.withColumn("_row_idx", F.monotonically_increasing_id())

    window = Window.partitionBy("ID", "MUESTRA", "RESULTADO") \
                   .orderBy(F.desc("_row_idx"))

    df_deduped = (
        df_with_idx
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_row_idx", "_rn")
    )

    duplicados_batch = df_clean.count() - df_deduped.count()
    print(f"✓ Deduplicación intra-batch: {duplicados_batch} duplicados removidos")
    return df_deduped


df_deduped = dedup_within_batch(df_clean)
filas_unicas = df_deduped.count()

# COMMAND ----------
# MAGIC %md ### Paso 4 — Agregar FECHA_COPIA

# COMMAND ----------
df_final = df_deduped.withColumn(
    "FECHA_COPIA",
    F.lit(FECHA_COPIA).cast("timestamp")
)

display(df_final.limit(5))

# COMMAND ----------
# MAGIC %md ### Paso 5 — Escribir en Delta Lake (historia completa)

# COMMAND ----------
def write_to_delta(df: DataFrame, path: str, mode: str = "append") -> None:
    """
    Delta Lake actúa como capa de historia / data lake.
    Guarda todos los registros históricos con partición por fecha.
    Permite time travel y auditoría completa.
    """
    (
        df.withColumn("_partition_date", F.to_date("FECHA_COPIA"))
        .write
        .format("delta")
        .mode(mode)
        .partitionBy("_partition_date")
        .option("mergeSchema", "true")
        .save(path)
    )
    print(f"✓ Datos escritos en Delta Lake: {path}")


write_to_delta(df_final, DELTA_TABLE_PATH)

# COMMAND ----------
# MAGIC %md ### Paso 6 — MERGE en SQL Server (dbo.Unificado)
# MAGIC Conserva el último registro: si ya existe la clave, actualiza FECHA_COPIA.

# COMMAND ----------
def upsert_to_sqlserver(df: DataFrame, jdbc_url: str, user: str, password: str) -> dict:
    """
    Escribe en SQL Server usando MERGE implícito:
    1. Vacía tabla staging temporal
    2. Carga batch completo en staging
    3. Ejecuta SP de MERGE en SQL Server
    
    Usa jdbc driver con pyJDBC / Spark JDBC.
    """
    props = {
        "user":     user,
        "password": password,
        "driver":   "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }

    # Escribir en tabla staging (truncate + insert para idempotencia)
    (
        df.select("ID", "MUESTRA", "RESULTADO", "FECHA_COPIA")
        .write
        .mode("overwrite")
        .option("truncate", "true")
        .jdbc(jdbc_url, "dbo.Staging_NuevasFilas", properties=props)
    )
    print("✓ Datos cargados en dbo.Staging_NuevasFilas")

    # Ejecutar el SP de MERGE vía JDBC
    conn_str = f"{jdbc_url};user={user};password={password}"
    import jaydebeapi  # disponible en Databricks via init script
    conn = jaydebeapi.connect(
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        jdbc_url,
        [user, password],
        "/databricks/driver/mssql-jdbc.jar"
    )
    try:
        curs = conn.cursor()
        curs.execute("EXEC dbo.usp_BulkUpsertFromStaging")
        conn.commit()
        print("✓ SP de MERGE ejecutado en SQL Server")
    finally:
        conn.close()

    return {"status": "ok"}


if JDBC_URL and DB_USER and DB_PASSWORD:
    upsert_to_sqlserver(df_final, JDBC_URL, DB_USER, DB_PASSWORD)
else:
    print("⚠️  JDBC no configurado — solo se escribió en Delta Lake")

# COMMAND ----------
# MAGIC %md ### Paso 7 — Log de ejecución en Delta Lake

# COMMAND ----------
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType

log_schema = StructType([
    StructField("run_timestamp",       TimestampType(), False),
    StructField("proceso",             StringType(),    False),
    StructField("gcs_uri",             StringType(),    True),
    StructField("filas_leidas",        IntegerType(),   False),
    StructField("filas_unicas",        IntegerType(),   False),
    StructField("filas_duplicadas",    IntegerType(),   False),
    StructField("estado",              StringType(),    False),
    StructField("mensaje",             StringType(),    True),
    StructField("duracion_segundos",   DoubleType(),    True),
])

import time
duracion = time.time()  # se calculó al inicio real; aquí simplificado

log_row = spark.createDataFrame(
    [(
        FECHA_COPIA,
        "databricks_etl_unificado",
        GCS_INPUT_URI,
        int(filas_leidas),
        int(filas_unicas),
        int(filas_leidas - filas_unicas),
        "OK",
        f"ETL completado. Delta: {DELTA_TABLE_PATH}",
        None,
    )],
    schema=log_schema
)

log_row.write.format("delta").mode("append").save(LOG_TABLE_PATH)
print(f"✓ Log guardado en Delta Lake: {LOG_TABLE_PATH}")
display(log_row)

# COMMAND ----------
# MAGIC %md ### ✅ Pipeline completado exitosamente
print("=" * 60)
print(f"  PIPELINE ETL COMPLETADO")
print(f"  Filas leídas     : {filas_leidas}")
print(f"  Filas únicas     : {filas_unicas}")
print(f"  Duplicados batch : {filas_leidas - filas_unicas}")
print(f"  FECHA_COPIA      : {FECHA_COPIA}")
print(f"  Delta Lake       : {DELTA_TABLE_PATH}")
print("=" * 60)
