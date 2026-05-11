# PI Data Engineer Challenge 2026

Pipeline ETL que carga `dbo.Unificado` desde un CSV semanal alojado en Azure Blob Storage. Está implementado en tres niveles de complejidad progresiva: un notebook básico con `pymssql`, un entorno Docker con scheduling automático via Ofelia, y un stack cloud completo con PySpark + Delta Lake + GCP.

---

## Niveles

| Nivel | Stack | Archivo | Scheduling |
|-------|-------|---------|------------|
| 1 — Básico | Python + pymssql | `notebooks/nivel_1_basico.ipynb` | librería `schedule` |
| 2 — Modular | Python + `src/` + Docker opcional | `notebooks/nivel_2_modular.ipynb` | Ofelia `0 5 * * MON` |
| 2 — Docker Compose | Docker + SQL Server + Ofelia | `docker/docker-compose.yml` | Ofelia `0 5 * * MON` |
| 3 — Cloud | PySpark + Delta Lake + GCP + Databricks | `notebooks/nivel_3_databricks.ipynb` | Cloud Scheduler (lunes 5 AM AR) |

Todos los niveles cubren los 7 requisitos del challenge:

| # | Req | Solución |
|---|-----|----------|
| a | Restaurar `.bak` / `.bacpac` | `sql/01_restore_db.sql` + `docker/docker-compose.yml` |
| b | Descargar CSV (cambia semanalmente) | `src/downloader.py` con MD5 para detectar cambios |
| c | Insertar en `dbo.Unificado` con `FECHA_COPIA` | MERGE upsert via pymssql / PySpark JDBC |
| d | Eliminar duplicados permanentemente | CTE + UNIQUE INDEX (`sql/02_fix_duplicates.sql`) |
| e | Tests e integridad | `tests/test_pipeline.py` + `sql/04_verify_integrity.sql` |
| f | Ejecutar todos los lunes a las 5 AM | `schedule` lib / Ofelia / Cloud Scheduler |
| g | Logs con métricas | `logs/` + `dbo.ETL_Logs` + Delta Lake |

---

## Nivel 1 — Notebook básico

Sin Docker, sin dependencias de cloud. Solo Python y `pymssql`. Útil para explorar el flujo completo paso a paso.

```bash
python -m venv .venv && pip install -r requirements.txt
source .venv/bin/activate
jupyter notebook notebooks/nivel_1_basico.ipynb
```

SQL Server debe estar en `localhost:1433`. Se puede usar el container del nivel 2 si no hay una instancia local:

```bash
cd docker && docker compose up -d sqlserver && cd ..
```

El notebook tiene celdas independientes para cada requisito (A→G). Ejecutar en orden con _Kernel › Restart & Run All_.

---

## Nivel 2 — Modular

Mismo flujo que el nivel 1 pero el código vive en `src/`. El notebook importa `src.etl_pipeline` y `src.downloader`.

```bash
source .venv/bin/activate
cd docker && docker compose up -d sqlserver && cd ..
jupyter notebook notebooks/nivel_2_modular.ipynb
```

El notebook detecta automáticamente si `pyodbc` está disponible y si no usa `pymssql` como fallback, sin cambiar nada a mano.

---

## Nivel 2 — Docker Compose

Levanta SQL Server, el container ETL, Adminer y el scheduler Ofelia en un solo comando. El pipeline corre automáticamente **todos los lunes a las 5 AM** mientras el entorno esté activo.

```bash
cd docker
docker compose up -d
docker compose logs -f etl      # logs en vivo
docker compose run --rm etl     # ejecución manual sin esperar al lunes
```

Adminer disponible en `http://localhost:8080` — Sistema: MS SQL, Servidor: `sqlserver`, Usuario: `sa`, Contraseña: `P@ssword2026!`.

Consultar logs desde SQL:

```bash
docker compose exec sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'P@ssword2026!' -d Testing_ETL \
  -Q "SELECT TOP 10 proceso, estado, filas_leidas, filas_insertadas, fecha_inicio \
      FROM dbo.ETL_Logs ORDER BY log_id DESC"
```

Variables de entorno opcionales en `docker/.env`:

```env
SA_PASSWORD=P@ssword2026!
RUN_MODE=local
GCS_BUCKET_NAME=pi-etl-data
GCP_CREDENTIALS_PATH=./secrets/gcp_service_account.json
DATABRICKS_HOST=https://dbc-xxx.cloud.databricks.com
DATABRICKS_TOKEN=dapi...
```

---

## Nivel 3 — GCP + Databricks

PySpark con Delta Lake para historial completo y time travel. El pipeline corre en un cluster Databricks y la infraestructura GCP se gestiona con Terraform.

### Requisitos

- GCP Project con facturación habilitada
- Terraform >= 1.7 y gcloud CLI instalados
- Workspace Databricks (Community Edition alcanza para demo)

### Infraestructura GCP

```bash
gcloud auth application-default login
cd gcp/terraform
cp terraform.tfvars.example terraform.tfvars   # completar project_id, tokens, etc.
terraform init && terraform plan
terraform apply
```

Recursos que crea: GCS Bucket (landing zone `raw/unificado/YYYY/MM/DD/`), Cloud Run Job, Cloud Scheduler (lunes 5 AM AR), Artifact Registry, Secret Manager y Cloud SQL (SQL Server 2019 Express).

```bash
# Build y push de la imagen
REGISTRY=$(terraform output -raw docker_registry)
docker build --platform linux/amd64 -t ${REGISTRY}/pi-etl:latest -f docker/Dockerfile ..
docker push ${REGISTRY}/pi-etl:latest

# Trigger manual sin esperar al lunes
gcloud scheduler jobs run pi-etl-weekly-trigger --location=us-central1
```

### Notebook Databricks

1. Workspace → Import → `notebooks/nivel_3_databricks.ipynb`
2. Cluster con DBR 14.3 LTS o superior, `pymssql` via init script (`databricks/init_mssql_driver.sh`) y la lib `mssql-jdbc-12.6.1.jre11` (Maven)
3. Run All — el notebook detecta `DATABRICKS_RUNTIME_VERSION` y configura los widgets automáticamente

Para crear el job programado:

```bash
databricks jobs create --json @databricks/job_config.json
# schedule: lunes 8:00 AM UTC = 5:00 AM Argentina
```

### Sync local → BigQuery

Para exportar los datos del SQL Server local a BigQuery sin pasar por Cloud Run:

```bash
GOOGLE_APPLICATION_CREDENTIALS=./secrets/gcp_service_account.json \
GCP_PROJECT_ID=pi-challenge-2026 \
GCP_BQ_DATASET=etl_pipeline \
SQL_SERVER_HOST=127.0.0.1 \
SQL_SERVER_PASS='P@ssword2026!' \
.venv/bin/python gcp/bigquery_sync.py

# Solo una tabla
.venv/bin/python gcp/bigquery_sync.py --table unificado
.venv/bin/python gcp/bigquery_sync.py --table logs
```

---

## Tests

```bash
source .venv/bin/activate
python -m pytest tests/test_pipeline.py -v
python -m pytest tests/ -v -k "integrity"
```

---

## Agente IA (opcional)

Consulta las tablas en lenguaje natural con un loop ReAct usando LangChain + Ollama. Solo ejecuta `SELECT`, cualquier otra operación es rechazada antes de llegar a la BD.

```bash
brew install ollama
ollama pull llama3.2:3b
source .venv/bin/activate
python agent/etl_agent.py
```

Ejemplos: _¿Cuántos registros hay en Unificado? ¿Hay duplicados? ¿Cuántas filas se insertaron la semana pasada? ¿Hubo errores en el último run?_

Herramientas disponibles: `consultar_datos`, `ver_logs_etl`, `verificar_calidad_datos`, `estadisticas_pipeline`.

---

## Estructura del proyecto

```
Challenge_2026/
├── notebooks/
│   ├── nivel_1_basico.ipynb
│   ├── nivel_2_modular.ipynb
│   └── nivel_3_databricks.ipynb
├── sql/
│   ├── 01_restore_db.sql
│   ├── 02_fix_duplicates.sql
│   ├── 03_prevent_duplicates_and_logs.sql
│   └── 04_verify_integrity.sql
├── src/
│   ├── downloader.py
│   └── etl_pipeline.py
├── databricks/
│   ├── etl_notebook.py
│   ├── job_config.json
│   └── init_mssql_driver.sh
├── gcp/
│   ├── bigquery_sync.py
│   ├── terraform/
│   └── cloud_run/
├── docker/
│   ├── Dockerfile
│   ├── docker-compose.yml
│   └── ofelia_config.ini
├── agent/
│   └── etl_agent.py
├── tests/
│   └── test_pipeline.py
├── logs/
├── requirements.txt
├── Testing_ETL.bak
└── Testing_ETL.bacpac
```

---

## Notas de diseño

**Delta Lake**: se usa en el nivel 3 por las transacciones ACID, time travel y el soporte nativo de MERGE. Permite reprocesar cualquier versión histórica del dataset sin tocar el SQL Server.

**MERGE en lugar de INSERT**: `WHEN MATCHED THEN UPDATE SET FECHA_COPIA = ...` actualiza el timestamp si el registro ya existe e inserta si es nuevo. El UNIQUE INDEX `(ID, MUESTRA, RESULTADO)` garantiza a nivel de BD que no haya duplicados aunque el proceso falle a mitad.

**GCS como landing zone**: desacopla la descarga del procesamiento. Si el job de Databricks falla, el CSV ya está en GCS y se puede reprocesar sin volver a descargarlo de Azure.

**Deduplicación en dos capas**: primero en el batch con `ROW_NUMBER()` en PySpark/SQL, y luego a nivel de BD con el UNIQUE INDEX. El CTE con `DELETE WHERE rn > 1` es la forma más eficiente en SQL Server sin tablas temporales.

---

## Referencias

- [Delta Lake — Quickstart](https://docs.delta.io/latest/quick-start.html)
- [Delta Lake — MERGE INTO](https://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge)
- [delta-spark — configuración con `configure_spark_with_delta_pip`](https://docs.delta.io/latest/quick-start.html#python)
- [PySpark — DataFrameWriter](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriter.html)
- [Databricks — Widgets](https://docs.databricks.com/en/notebooks/widgets.html)
- [Databricks — Jobs REST API](https://docs.databricks.com/api/workspace/jobs)
- [GCP — Cloud Run Jobs](https://cloud.google.com/run/docs/create-jobs)
- [GCP — Cloud Scheduler](https://cloud.google.com/scheduler/docs/quickstart)
- [Terraform — google provider](https://registry.terraform.io/providers/hashicorp/google/latest/docs)
- [SQL Server — MERGE statement](https://learn.microsoft.com/en-us/sql/t-sql/statements/merge-transact-sql)
- [SQL Server — Restore from .bak](https://learn.microsoft.com/en-us/sql/relational-databases/backup-restore/restore-a-database-backup-using-ssms)
- [pymssql — documentación](https://www.pymssql.org/en/stable/)
- [LangChain — ReAct agent](https://python.langchain.com/docs/how_to/migrate_agent_executor/)
- [Ofelia — scheduler para Docker](https://github.com/mcuadros/ofelia)
