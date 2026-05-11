# ============================================================
# Dockerfile — PI Data Engineer Challenge 2026
# ETL Orchestrator container
# Multi-stage build para imagen mínima en producción
# ============================================================

# ── Stage 1: Builder ──────────────────────────────────────────────────────────
FROM --platform=linux/amd64 python:3.11-slim AS builder

WORKDIR /build

# Instalar dependencias del sistema para pyodbc / JDBC
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        g++ \
        unixodbc-dev \
        curl \
        gnupg2 \
    && rm -rf /var/lib/apt/lists/*

# Instalar Microsoft ODBC Driver 18 para SQL Server
RUN curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
       > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip \
    && pip install --prefix=/install --no-cache-dir -r requirements.txt

# ── Stage 2: Runtime ──────────────────────────────────────────────────────────
FROM --platform=linux/amd64 python:3.11-slim AS runtime

LABEL maintainer="PI Data Engineering Challenge 2026" \
      version="1.0.0" \
      description="ETL Pipeline: Azure Blob CSV → GCS → SQL Server"

WORKDIR /app

# Instalar dependencias runtime (sin reinstalar msodbcsql18)
RUN apt-get update && apt-get install -y --no-install-recommends \
        unixodbc \
        libgomp1 \
        libgssapi-krb5-2 \
    && rm -rf /var/lib/apt/lists/*

# Copiar ODBC driver directamente desde el builder (más confiable que reinstalar)
COPY --from=builder /opt/microsoft /opt/microsoft
COPY --from=builder /etc/odbcinst.ini /etc/odbcinst.ini

# Copiar paquetes Python instalados
COPY --from=builder /install /usr/local

# Copiar código fuente
COPY src/ ./src/
COPY sql/ ./sql/

# Crear directorios de trabajo
RUN mkdir -p /app/logs /tmp/etl

# Usuario no-root para seguridad
RUN useradd -m -u 1000 etluser && chown -R etluser:etluser /app
USER etluser

# Variables de entorno con defaults seguros
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    LOG_LEVEL=INFO

HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
    CMD python -c "import src.etl_pipeline; print('ok')" || exit 1

CMD ["python", "-m", "src.etl_pipeline"]
