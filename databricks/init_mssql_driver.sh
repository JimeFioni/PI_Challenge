#!/bin/bash
# init_mssql_driver.sh
# Script de inicialización del cluster Databricks
# Descarga el driver JDBC de SQL Server en cada nodo

set -euo pipefail

DRIVER_VERSION="12.6.1.jre11"
DRIVER_JAR="mssql-jdbc-${DRIVER_VERSION}.jar"
DRIVER_URL="https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/${DRIVER_VERSION}/${DRIVER_JAR}"
DEST="/databricks/driver/${DRIVER_JAR}"

if [ ! -f "$DEST" ]; then
    echo "[init] Descargando SQL Server JDBC driver..."
    curl -fsSL "$DRIVER_URL" -o "$DEST"
    echo "[init] Driver instalado: $DEST"
else
    echo "[init] Driver ya presente: $DEST"
fi
