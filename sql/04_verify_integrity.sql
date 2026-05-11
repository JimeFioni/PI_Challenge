-- ============================================================
-- Script 04: Verificación de integridad post-proceso
-- PI Data Engineer Challenge 2026
-- ============================================================

USE Testing_ETL;
GO

PRINT '===== VERIFICACIÓN DE INTEGRIDAD =====';

-- 1. Sin duplicados activos
SELECT 
    'Duplicados en tabla final' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN '✓ OK' ELSE '✗ HAY DUPLICADOS' END AS resultado,
    COUNT(*) AS valor
FROM (
    SELECT ID, MUESTRA, RESULTADO, COUNT(*) AS cnt
    FROM dbo.Unificado
    GROUP BY ID, MUESTRA, RESULTADO
    HAVING COUNT(*) > 1
) dup;

-- 2. Ningún registro sin FECHA_COPIA
SELECT 
    'Registros sin FECHA_COPIA' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN '✓ OK' ELSE '✗ HAY NULLS' END AS resultado,
    COUNT(*) AS valor
FROM dbo.Unificado
WHERE FECHA_COPIA IS NULL;

-- 3. Últimas 10 ejecuciones del log ETL
SELECT TOP 10
    log_id,
    fecha_ejecucion,
    proceso,
    filas_leidas,
    filas_insertadas,
    filas_actualizadas,
    estado,
    duracion_segundos,
    LEFT(mensaje, 100) AS mensaje_corto
FROM dbo.ETL_Logs
ORDER BY fecha_ejecucion DESC;

-- 4. Estadísticas generales de la tabla
SELECT
    MIN(FECHA_COPIA) AS primera_copia,
    MAX(FECHA_COPIA) AS ultima_copia,
    COUNT(*)         AS total_registros,
    COUNT(DISTINCT ID) AS ids_unicos
FROM dbo.Unificado;
GO
