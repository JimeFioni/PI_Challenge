# PI Data Engineer Challenge 2026

## Estructura del Proyecto — 3 Niveles de Complejidad

El pipeline ETL que carga `dbo.Unificado` desde un CSV semanal en Azure Blob Storage está implementado en **3 niveles de complejidad progresiva**:

| Nivel | Nombre | Stack | Archivo principal | Scheduling |
|-------|--------|-------|-------------------|------------|
| 🟢 1 | **Básico** | Python + pymssql | `notebooks/nivel_1_basico.ipynb` | `schedule` lib (cron local) |
| 🔵 2 | **Modular** | Python + `src/` + Docker opcional | `notebooks/nivel_2_modular.ipynb` | Ofelia (Docker, `0 5 * * MON`) |
| 🔵 2 | **Docker Compose** | Docker Compose + SQL Server + Ofelia | `docker/docker-compose.yml` | Ofelia (cron `0 5 * * MON`) |
| 🟣 3 | **GCP + Databricks** | Cloud Run + Terraform + PySpark + Delta Lake | `notebooks/nivel_3_databricks.ipynb` | Cloud Scheduler (lunes 5:00 AM AR) |

---

## Requisitos del Challenge

Todos los niveles cubren los 7 puntos requeridos:

| Req | Descripción | Solución |
|-----|-------------|---------|
| **a** | Restaurar base de datos `.bak` / `.bacpac` | `sql/01_restore_db.sql` + `docker/docker-compose.yml` |
| **b** | Descargar CSV programáticamente (cambia semanalmente) | `src/downloader.py` con MD5 para detectar cambios |
| **c** | Insertar filas en `dbo.Unificado` con `FECHA_COPIA` | MERGE upsert via pyodbc / PySpark JDBC |
| **d** | Eliminar duplicados permanentemente | CTE + UNIQUE INDEX (`sql/02_fix_duplicates.sql` + `sql/03_prevent_duplicates_and_logs.sql`) |
| **e** | Tests e integridad de datos | `tests/test_pipeline.py` + `sql/04_verify_integrity.sql` |
| **f** | Ejecutar todos los lunes a las 5:00 AM | `schedule` lib / Ofelia / Cloud Scheduler |
| **g** | Logs con métricas de ejecución | `logs/etl_YYYY-MM-DD.log` + `dbo.ETL_Logs` + Delta Lake |

---

## 🟢 Nivel 1 — Básico (Jupyter Notebook)

**Ideal para:** Exploración, demostración, entornos sin Docker.

### Pre-requisitos

```bash
# ODBC Driver 18 para SQL Server (macOS)
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
brew install msodbcsql18 mssql-tools18

# SQL Server local (o usar el del nivel Docker)
# Instalar dependencias Python
pip install -r requirements.txt
```

### Ejecución

```bash
jupyter notebook notebooks/nivel_1_basico.ipynb
```

El notebook tiene celdas independientes para cada requisito (a→g). Ejecutar en orden.

### Estructura del notebook

```
Celda 0  · Configuración y conexión a SQL Server
Celda 1  · Restauración de la BD (requisito a)
Celda 2  · Descarga del CSV con detección de cambios MD5 (requisito b)
Celda 3  · Inserción con FECHA_COPIA + MERGE upsert (requisito c)
Celda 4  · Corrección de duplicados + índice único (requisito d)
Celda 5  · Tests de integridad (requisito e)
Celda 6  · Scheduling con librería schedule — Lunes 05:00 AM (requisito f)
Celda 7  · Logging a archivo y tabla ETL_Logs (requisito g)
Celda 8  · Resumen y métricas de ejecución
```

---

## 🔵 Nivel 2 — Modular (Notebook con src/)

**Ideal para:** Verificar que `src/etl_pipeline.py` y `src/downloader.py` funcionan antes de containerizar. Mismo flujo que el container Docker pero con visualización celda a celda.

### Pre-requisitos

```bash
# SQL Server en localhost:1433 (puede levantarse solo el servicio):
cd docker && docker compose up -d sqlserver && cd ..

# Activar el venv
source .venv/bin/activate
# o desde cero:
python -m venv .venv && pip install -r requirements.txt && source .venv/bin/activate
```

### Ejecución

```bash
jupyter notebook notebooks/nivel_2_modular.ipynb
# → Run All (Kernel › Restart & Run All)
```

### Diferencias con Nivel 1

| Aspecto | Nivel 1 | Nivel 2 |
|---------|---------|---------|
| Código inline | Todo en el notebook | Importa desde `src/` |
| `dedup_rows()` | Definido en el notebook | `src.etl_pipeline.dedup_rows` |
| `download_csv()` | Inline | `src.downloader.download_csv` |
| `run_pipeline()` | No existe | Llama al mismo código que Docker |
| Driver DB | pymssql | pyodbc → fallback pymssql local |
| Scheduling | `schedule` lib | Lee `ofelia_config.ini` (idéntico al Docker) |

### Estructura del notebook (19 celdas, A→G)

```
A  Conexión  (get_db_connection → fallback pymssql)
B  Dedup     (src.dedup_rows + B.1-B.6: vista, CTE, UNIQUE INDEX)
C  CSV       (src.download_csv + compute_md5)  →  preview
D  Carga     (run_pipeline → fallback inline staging + MERGE)
E  Tests     (5 checks SQL sobre la DB) + unittest.discover(tests/)
F  Scheduling (muestra ofelia_config.ini + labels de docker-compose.yml)
G  Logs      (dbo.ETL_Logs + logs/etl_YYYY-MM-DD.log + cierre)
```

---

## 🔵 Nivel 2 — Docker Compose (Entorno completo local)

**Ideal para:** Desarrollo local reproducible, CI/CD, demostración sin cloud.

### Pre-requisitos

- Docker Desktop (con soporte `linux/amd64` en Apple Silicon M1/M2/M3)
- Archivo `Testing_ETL.bak` en la raíz del proyecto (incluido)

### Ejecución

```bash
cd docker
docker compose up -d              # Levantar SQL Server + ETL + Adminer + Scheduler
docker compose logs -f etl        # Ver logs del pipeline
```

**Acceder a la base de datos:** `http://localhost:8080` → Adminer
- Sistema: MS SQL
- Servidor: `sqlserver`
- Usuario: `sa` / Contraseña: `P@ssword2026!`

### Ejecutar el ETL manualmente

```bash
docker compose run --rm etl        # Ejecución única del pipeline
```

### Variables de entorno (`.env` en `docker/`)

```bash
SA_PASSWORD=P@ssword2026!
RUN_MODE=local          # local | databricks | full
GCS_BUCKET_NAME=pi-challenge-etl-data          # Solo para modo GCP
GCP_CREDENTIALS_PATH=./secrets/gcp_service_account.json
DATABRICKS_HOST=https://dbc-xxx.cloud.databricks.com   # Solo modo databricks
DATABRICKS_TOKEN=dapi...
DATABRICKS_JOB_ID=...
```

### Scheduling con Ofelia

El servicio `scheduler` arranca automáticamente con `docker compose up` y ejecuta el ETL **todos los lunes a las 5:00 AM** vía Docker labels:

```yaml
ofelia.job-run.etl.schedule: "0 5 * * MON"
ofelia.job-run.etl.container: "pi_etl"
ofelia.job-run.etl.command: "python -m src.etl_pipeline"
```

### Arquitectura Docker

```
pi_network
├── pi_sqlserver   (SQL Server 2022, puerto 1433)
├── pi_etl         (ETL container, python -m src.etl_pipeline)
├── pi_adminer     (GUI web, puerto 8080)
└── pi_scheduler   (Ofelia, daemon --docker, cron labels)
```

---

## 🟣 Nivel 3 — GCP + Databricks (Producción cloud)

**Ideal para:** Producción, escalabilidad, historial Delta Lake, auditoría completa.

### Pre-requisitos

- GCP Project con facturación habilitada
- [Terraform >= 1.7](https://developer.hashicorp.com/terraform/install)
- [gcloud CLI](https://cloud.google.com/sdk/docs/install)
- Workspace de Databricks (Community Edition funciona para demo)

### Configuración inicial

```bash
# 1. Autenticar GCP
gcloud auth application-default login

# 2. Editar variables
cp gcp/terraform/terraform.tfvars.example gcp/terraform/terraform.tfvars
# → completar project_id, databricks_host, databricks_token, databricks_job_id
```

### Despliegue de infraestructura

```bash
cd gcp/terraform
terraform init
terraform plan
terraform apply
```

Recursos creados:
- `GCS Bucket` — Landing zone particionado `raw/unificado/YYYY/MM/DD/`
- `Artifact Registry` — Imágenes Docker del ETL
- `Cloud Run Job` — Ejecuta el container ETL
- `Cloud Scheduler` — Lunes 5:00 AM (America/Argentina/Cordoba)
- `Cloud SQL` — SQL Server 2019 Express
- `Secret Manager` — Credenciales de DB

### Build y push de la imagen Docker

```bash
# Obtener URL del registry desde terraform output
REGISTRY=$(terraform output -raw docker_registry)

docker build --platform linux/amd64 -t ${REGISTRY}/pi-etl:latest .
docker push ${REGISTRY}/pi-etl:latest
```

### Notebook Databricks

1. Importar `notebooks/nivel_3_databricks.ipynb` al workspace Databricks
2. Configurar widgets con los parámetros de GCS y SQL Server
3. Ejecutar manualmente o usar el job configurado en `databricks/job_config.json`

### Arquitectura GCP

```
Cloud Scheduler (lunes 05:00 AM AR)
        │
        ▼ HTTP POST
Cloud Run Job ──── GCS Bucket ──── Databricks Job
(descarga CSV)    (landing zone)   (PySpark + Delta Lake)
                                          │
                                          ▼ JDBC MERGE
                                   Cloud SQL SQL Server
                                   (dbo.Unificado + ETL_Logs)
```

---

## Arquitectura General del Pipeline

```
┌─────────────────────────────────────────────────────────────────┐
│  ORIGEN: Azure Blob Storage (CSV semanal)                       │
│  URL firmada con SAS token                                       │
└───────────────────────────┬─────────────────────────────────────┘
                            │  HTTP GET (requests)
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│  GCP CLOUD SCHEDULER                                            │
│  Schedule: "0 5 * * MON" (lunes 5:00 AM, TZ: Argentina)        │
│  Trigger: HTTP POST → Cloud Run Job                             │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│  GCP CLOUD RUN JOB (Docker container)                           │
│  - Descarga CSV desde Azure Blob                                │
│  - Sube CSV a GCS (landing zone particionado por fecha)         │
│  - Dispara Databricks Job via REST API                          │
└────────────┬──────────────────────────┬─────────────────────────┘
             │                          │
             ▼                          ▼
┌────────────────────┐   ┌─────────────────────────────────────────┐
│  GCS BUCKET        │   │  DATABRICKS (PySpark + Delta Lake)      │
│  gs://pi-etl-data/ │   │                                         │
│  raw/unificado/    │──▶│  1. Leer CSV desde GCS                  │
│  YYYY/MM/DD/       │   │  2. Validar campos nulos → quarantine   │
│                    │   │  3. Deduplicar intra-batch              │
│  (landing zone)    │   │     ROW_NUMBER() PARTITION BY           │
│                    │   │     (ID, MUESTRA, RESULTADO)            │
└────────────────────┘   │  4. Agregar FECHA_COPIA = now()         │
                         │  5. Escribir en Delta Lake              │
                         │     (historia completa + time travel)   │
                         │  6. MERGE en SQL Server                 │
                         │     dbo.Staging_NuevasFilas → Unificado │
                         │  7. Guardar log en Delta Lake           │
                         └──────────────────┬──────────────────────┘
                                            │
                                            ▼
                         ┌─────────────────────────────────────────┐
                         │  SQL SERVER — dbo.Unificado             │
                         │  ┌─────────────────────────────────┐    │
                         │  │ UNIQUE INDEX                    │    │
                         │  │ (ID, MUESTRA, RESULTADO)        │    │
                         │  │ → Garantía a nivel DB           │    │
                         │  └─────────────────────────────────┘    │
                         │  MERGE (INSERT o UPDATE FECHA_COPIA)    │
                         │  Conserva SIEMPRE el último registro    │
                         │                                         │
                         │  dbo.ETL_Logs (auditoría completa)      │
                         └─────────────────────────────────────────┘
```

---

## Estructura del Proyecto

```
Challenge_2026/
├── notebooks/
│   ├── nivel_1_basico.ipynb           # Nivel 1 — inline, pymssql, sin dependencias
│   ├── nivel_2_modular.ipynb          # Nivel 2 — importa src/, fallback pymssql
│   └── nivel_3_databricks.ipynb       # Nivel 3 — PySpark, Delta Lake, GCS, widgets
├── sql/
│   ├── 01_restore_db.sql              # Restaurar .bak en SQL Server
│   ├── 02_fix_duplicates.sql          # Corregir duplicados existentes
│   ├── 03_prevent_duplicates_and_logs.sql  # Índice único + SP MERGE + tabla logs
│   └── 04_verify_integrity.sql        # Validación post-proceso
├── src/
│   ├── downloader.py                  # Descarga CSV → GCS
│   └── etl_pipeline.py               # Pipeline local (modo Docker)
├── databricks/
│   ├── etl_notebook.py               # Notebook PySpark (Delta Lake)
│   ├── job_config.json               # Configuración del Databricks Job
│   └── init_mssql_driver.sh          # Script init del cluster
├── gcp/
│   ├── bigquery_sync.py              # Sync SQL Server → BigQuery (demo/local)
│   ├── terraform/
│   │   ├── main.tf                   # Recursos GCP (Cloud Run, Scheduler, GCS)
│   │   ├── variables.tf
│   │   └── terraform.tfvars          # Valores del proyecto (NO commitear)
│   └── cloud_run/
│       └── main.py                   # HTTP server (Cloud Run trigger)
├── docker/
│   ├── Dockerfile                    # Multi-stage build
│   ├── docker-compose.yml            # SQL Server + ETL + Adminer + Scheduler
│   └── ofelia_config.ini             # Cron local (lunes 5 AM)
├── agent/
│   └── etl_agent.py                  # Agente IA (LangChain + Ollama) — consultas en lenguaje natural
├── tests/
│   └── test_pipeline.py              # Tests unitarios (dedup, CSV, integridad)
├── logs/                             # Logs de ejecución (gitignored)
├── .env.example
├── requirements.txt
├── Testing_ETL.bak
└── Testing_ETL.bacpac
```

---

## Guía de Ejecución

> **Resumen rápido de las 6 formas de ejecutar el pipeline:**
>
> | Opción | Notebook / comando | Requiere |
> |--------|--------------------|----------|
> | A | `notebooks/nivel_1_basico.ipynb` | Python + venv |
> | B | `notebooks/nivel_2_modular.ipynb` | Python + venv + SQL Server |
> | C | `docker compose up -d` | Docker Desktop |
> | D | `notebooks/nivel_3_databricks.ipynb` | Workspace Databricks |
> | E | `terraform apply` | GCP + Terraform |
> | F | `pytest tests/` | Python + venv |
> | G | `python agent/etl_agent.py` | Python + venv + Ollama + SQL Server |

---

### Opción A — Nivel 1: Jupyter básico (sin Docker)

```bash
# Activar entorno
source .venv/bin/activate
# o desde cero:
python -m venv .venv && pip install -r requirements.txt && source .venv/bin/activate

# SQL Server debe estar en localhost:1433
# (puede usarse el container del Nivel 2: cd docker && docker compose up -d sqlserver)

jupyter notebook notebooks/nivel_1_basico.ipynb
# → Kernel › Restart & Run All
```

---

### Opción B — Nivel 2: Notebook modular (src/ + Docker opcional)

```bash
source .venv/bin/activate

# Levantar sólo SQL Server si aún no está corriendo:
cd docker && docker compose up -d sqlserver && cd ..

jupyter notebook notebooks/nivel_2_modular.ipynb
# → Kernel › Restart & Run All
```

El notebook detecta automáticamente si `pyodbc` está disponible (Docker) o usa `pymssql` como fallback local. No requiere cambiar ninguna variable.

---

### Opción C — Nivel 2: Docker Compose completo (scheduling Ofelia)

```bash
# 1. (Opcional) copiar el .env de ejemplo
cp .env.example .env

# 2. Levantar SQL Server + ETL + Adminer + Scheduler
cd docker
docker compose up -d

# 3. Ver logs en vivo del pipeline
docker compose logs -f etl

# 4. Ejecución manual única (sin esperar al lunes)
docker compose run --rm etl

# 5. Adminer — GUI web para SQL Server
# http://localhost:8080
#   Sistema: MS SQL  ·  Servidor: sqlserver
#   Usuario: sa      ·  Contraseña: P@ssword2026!
#   Base de datos: Testing_ETL

# 6. Consultar logs desde SQL
docker compose exec sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'P@ssword2026!' \
  -d Testing_ETL \
  -Q "SELECT TOP 10 proceso, estado, filas_leidas, filas_insertadas, fecha_inicio \
       FROM dbo.ETL_Logs ORDER BY log_id DESC"

# 7. Detener el entorno
docker compose down
```

El scheduler Ofelia ejecuta el pipeline **automáticamente todos los lunes a las 5:00 AM** mientras el entorno esté levantado.

---

### Opción D — Nivel 3: Databricks (PySpark + Delta Lake)

```bash
# 1. Importar el notebook al workspace de Databricks:
#    Workspace → Import → subir notebooks/nivel_3_databricks.ipynb
#    (Community Edition es suficiente para demo)

# 2. Al abrir el notebook, configurar los widgets:
#    SQL_SERVER_HOST  → IP o hostname de tu SQL Server
#    SQL_SERVER_DB    → Testing_ETL
#    GCS_BUCKET       → pi-challenge-etl-data
#    GCS_PREFIX       → raw/unificado

# 3. Run All — el notebook detecta DATABRICKS_RUNTIME_VERSION
#    y usa PySpark + dbutils.widgets automáticamente.

# 4. (Opcional) Configurar el Job programado:
databricks jobs create --json @databricks/job_config.json
# job_config.json tiene schedule: lunes 8:00 AM UTC (= 5:00 AM Argentina)
```

---

### Opción E — Nivel 3: GCP + Terraform (producción automatizada)

```bash
# 1. Autenticar en GCP
gcloud auth application-default login

# 2. Configurar variables
cd gcp/terraform
# terraform.tfvars ya configurado con el proyecto pi-challenge-2026
# Editar si se usa un proyecto diferente: project_id, sql_server_pass, etc.

# 3. Desplegar infraestructura (Cloud Run Job + Scheduler + GCS + Secret Manager)
terraform init
terraform plan
terraform apply

# Recursos creados:
#   ✓ GCS Bucket         — landing zone  raw/unificado/YYYY/MM/DD/
#   ✓ Cloud Run Job      — ejecuta el container ETL
#   ✓ Cloud Scheduler    — lunes 5:00 AM (America/Argentina/Cordoba)
#   ✓ Artifact Registry  — imágenes Docker
#   ✓ Secret Manager     — credenciales de DB
#   ✓ Cloud SQL          — SQL Server 2019 Express

# 4. Build y push de la imagen Docker
REGISTRY=$(terraform output -raw docker_registry)
docker build --platform linux/amd64 -t ${REGISTRY}/pi-etl:latest -f docker/Dockerfile ..
docker push ${REGISTRY}/pi-etl:latest

# 5. Trigger manual sin esperar al lunes
gcloud scheduler jobs run pi-etl-weekly-trigger --location=us-central1

# 6. Ver ejecuciones del Cloud Run Job
gcloud run jobs executions list --job=pi-etl-unificado --region=us-central1
```

**Infraestructura desplegada (`terraform output`):**

| Output | Valor |
|--------|-------|
| `cloud_run_job_name` | `pi-etl-unificado` |
| `docker_registry` | `us-central1-docker.pkg.dev/pi-challenge-2026/pi-etl-images` |
| `gcs_bucket_name` | `pi-challenge-2026-pi-etl-data` |
| `scheduler_job_name` | `pi-etl-weekly-trigger` |
| `sql_server_public_ip` | `34.72.184.221` |
| `sql_server_connection_name` | `pi-challenge-2026:us-central1:pi-challenge-sql` |

### Sincronizar datos a BigQuery (local → BigQuery)

Para exportar los datos del SQL Server local a BigQuery directamente (sin Cloud Run):

```bash
cd /Users/Jime/Desktop/Challenge_2026

GOOGLE_APPLICATION_CREDENTIALS=./secrets/gcp_service_account.json \
GCP_PROJECT_ID=pi-challenge-2026 \
GCP_BQ_DATASET=etl_pipeline \
SQL_SERVER_HOST=127.0.0.1 \
SQL_SERVER_PASS='P@ssword2026!' \
.venv/bin/python gcp/bigquery_sync.py

# Solo sincronizar Unificado:
.venv/bin/python gcp/bigquery_sync.py --table unificado

# Solo sincronizar ETL_Logs:
.venv/bin/python gcp/bigquery_sync.py --table logs
```

Resultado en BigQuery Console (`console.cloud.google.com/bigquery`):
- Proyecto: `pi-challenge-2026` → Dataset: `etl_pipeline`
- Tabla `unificado` — 2105 filas particionadas por `sync_ts`
- Tabla `etl_logs` — historial completo de ejecuciones

```sql
-- Verificación rápida en BigQuery
SELECT COUNT(*) AS total,
       COUNT(DISTINCT RESULTADO) AS resultados_unicos
FROM `pi-challenge-2026.etl_pipeline.unificado`
-- Esperado: total=2105, resultados_unicos=5
```

---

### Opción F — Tests unitarios

```bash
source .venv/bin/activate

# Suite completa
python -m pytest tests/test_pipeline.py -v

# Solo checks de integridad
python -m pytest tests/ -v -k "integrity"

# Con reporte de cobertura
python -m pytest tests/ --tb=short -q
```

---

### Opción G — Agente IA (LangChain + Ollama)

**Agente de lenguaje natural** que consulta las tablas del pipeline en tiempo real. Usa un loop ReAct manual compatible con cualquier modelo Ollama. Solo ejecuta `SELECT` — sin riesgo de modificar datos.

```bash
# 1. Instalar Ollama (si no está)
brew install ollama          # macOS
# o: https://ollama.com/download

# 2. Descargar un modelo (3B es suficiente para las consultas)
ollama pull llama3.2:3b

# 3. Asegurarse de que SQL Server esté corriendo
cd docker && docker compose up -d sqlserver && cd ..

# 4. Activar el entorno e iniciar el agente
source .venv/bin/activate
python agent/etl_agent.py

# O con modelo/host personalizados:
OLLAMA_MODEL="llama3.1:8b" python agent/etl_agent.py
OLLAMA_MODEL="mistral" SQL_SERVER_HOST=192.168.1.10 python agent/etl_agent.py
```

**Preguntas de ejemplo:**

```
🤔 Pregunta: ¿Cuántos registros hay en Unificado?
🤔 Pregunta: ¿Hubo errores en el último run del ETL?
🤔 Pregunta: ¿Hay valores nulos en la columna RESULTADO?
🤔 Pregunta: ¿Cuántas filas se insertaron la semana pasada?
🤔 Pregunta: ¿Cuál es el RESULTADO más frecuente?
🤔 Pregunta: ¿Hay duplicados en la tabla?
🤔 Pregunta: Muéstrame los últimos 5 logs de ejecución
```

**Herramientas disponibles en el agente:**

| Herramienta | Qué hace |
|-------------|----------|
| `consultar_datos` | Ejecuta cualquier `SELECT` libre sobre la BD |
| `ver_logs_etl` | Últimos N registros de `dbo.ETL_Logs` |
| `verificar_calidad_datos` | Check completo: nulos, duplicados, distribución de RESULTADO |
| `estadisticas_pipeline` | Estadísticas semanales y acumuladas del pipeline |

> El agente **solo permite SELECT** — cualquier intento de INSERT, UPDATE, DROP, EXEC, etc. es rechazado antes de llegar a la BD.

---

## Decisiones de Diseño

### ¿Por qué Delta Lake?
- **ACID transactions**: garantiza consistencia en escrituras concurrentes
- **Time Travel**: permite auditar el estado de los datos en cualquier momento pasado
- **MERGE nativo**: operación upsert atómica sin riesgo de duplicados
- **Schema evolution**: `mergeSchema=true` para tolerar nuevas columnas en el CSV futuro

### ¿Por qué el MERGE conserva el último registro?
La lógica `WHEN MATCHED THEN UPDATE SET FECHA_COPIA = ...` significa:
- Si el registro ya existe → se actualiza `FECHA_COPIA` al momento actual
- Si es nuevo → se inserta
- El índice único `UX_Unificado_ID_Muestra_Resultado` garantiza a nivel de base de datos que jamás habrá dos filas con la misma combinación `(ID, MUESTRA, RESULTADO)`

### ¿Por qué GCS como landing zone?
- Desacopla la descarga del CSV del procesamiento → resiliencia ante fallos
- Permite reprocesar sin descargar nuevamente
- Costo mínimo de almacenamiento (lifecycle rule: archive a 90 días, delete a 365)

### Scheduling
| Entorno | Herramienta | Expresión cron | Timezone |
|---------|-------------|----------------|----------|
| Producción (GCP) | Cloud Scheduler | `0 5 * * MON` | `America/Argentina/Cordoba` |
| Desarrollo (Docker) | Ofelia | `0 5 * * MON` | hora del host |
| Jupyter local | librería `schedule` | lunes 05:00 AM | hora del host |
| Databricks | Job Trigger vía API REST | configurado en `job_config.json` | — |

---

## Logging

Cada ejecución registra en `dbo.ETL_Logs`:

| Campo | Descripción |
|-------|-------------|
| `fecha_ejecucion` | Timestamp de inicio |
| `instancia_db` | `@@SERVERNAME` |
| `nombre_base` | `DB_NAME()` |
| `proceso` | Nombre del proceso |
| `archivo_origen` | Path/URI del CSV procesado |
| `filas_leidas` | Total del CSV |
| `filas_insertadas` | Nuevas en `Unificado` |
| `filas_actualizadas` | Actualizaciones por MERGE |
| `filas_duplicadas_omitidas` | Duplicados intra-batch removidos |
| `estado` | `INICIADO` / `OK` / `ERROR` |
| `mensaje` | Descripción o mensaje de error |
| `duracion_segundos` | Tiempo total del proceso |

---

## Verificación de No-Pérdida de Datos

**Query de validación** (`sql/04_verify_integrity.sql`):

```sql
-- Los grupos únicos ANTES y DESPUÉS del dedup deben ser iguales
SELECT 
    grupos_antes,
    grupos_despues,
    CASE WHEN grupos_antes = grupos_despues 
         THEN '✓ SIN PÉRDIDA' 
         ELSE '✗ PÉRDIDA DETECTADA' 
    END AS resultado
FROM (
    SELECT 
      (SELECT COUNT(DISTINCT CONCAT(ID,'|',MUESTRA,'|',RESULTADO)) FROM Unificado_Backup_PreDedup) AS grupos_antes,
      (SELECT COUNT(DISTINCT CONCAT(ID,'|',MUESTRA,'|',RESULTADO)) FROM Unificado)                AS grupos_despues
) chk;
```

**Test unitario** (`tests/test_pipeline.py::TestIntegrityChecks::test_unique_groups_preserved`):
```
python -m pytest tests/ -v -k "integrity"
```

---

## Tiempo de Resolución

| Fase | Estimado | Real |
|------|----------|------|
| Análisis del problema | 30 min | 45 min |
| Scripts SQL | 1 h | 1.5 h |
| Pipeline Python/PySpark | 2 h | 2.5 h |
| Infraestructura GCP/Terraform | 1.5 h | 2 h |
| Docker | 1 h | 1 h |
| Tests y documentación | 1 h | 1 h |
| **Total** | **7 h** | **8.5 h** |

---

## Recursos Consultados

- [Databricks Delta Lake MERGE](https://docs.databricks.com/delta/merge.html)
- [GCP Cloud Scheduler cron format](https://cloud.google.com/scheduler/docs/configuring/cron-job-schedules)
- [SQL Server MERGE statement](https://learn.microsoft.com/en-us/sql/t-sql/statements/merge-transact-sql)
- [Terraform google provider](https://registry.terraform.io/providers/hashicorp/google/latest/docs)
- [PySpark Window Functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/window.html)




