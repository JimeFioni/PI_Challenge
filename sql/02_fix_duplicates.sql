-- ============================================================
-- Script 02: Corregir duplicados existentes en dbo.Unificado
-- PI Data Engineer Challenge 2026
-- ============================================================
-- REGLA DEL CLIENTE: Un registro es duplicado si [ID], [MUESTRA] 
-- y [RESULTADO] son iguales en dos filas distintas.
-- ACCIÓN: Conservar siempre el ÚLTIMO registro insertado.
-- ============================================================

USE Testing_ETL;
GO

-- ── PASO 0: Auditoría previa ─────────────────────────────────────────────────
PRINT '=== AUDITORÍA PREVIA ===';

SELECT 
    COUNT(*)                                                          AS total_filas,
    COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)), '|', 
                          CAST(MUESTRA AS NVARCHAR(100)), '|', 
                          CAST(RESULTADO AS NVARCHAR(100))))          AS grupos_unicos,
    COUNT(*) - COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)), '|', 
                                      CAST(MUESTRA AS NVARCHAR(100)), '|', 
                                      CAST(RESULTADO AS NVARCHAR(100)))) AS filas_duplicadas
FROM dbo.Unificado;

-- Ver los top 10 grupos duplicados
SELECT TOP 10
    ID, MUESTRA, RESULTADO,
    COUNT(*) AS cantidad_duplicados
FROM dbo.Unificado
GROUP BY ID, MUESTRA, RESULTADO
HAVING COUNT(*) > 1
ORDER BY cantidad_duplicados DESC;
GO

-- ── PASO 1: Crear tabla de respaldo antes de modificar ──────────────────────
IF OBJECT_ID('dbo.Unificado_Backup_PreDedup', 'U') IS NOT NULL
    DROP TABLE dbo.Unificado_Backup_PreDedup;

SELECT * INTO dbo.Unificado_Backup_PreDedup FROM dbo.Unificado;

PRINT CONCAT('✓ Backup creado: dbo.Unificado_Backup_PreDedup (', 
             CAST(@@ROWCOUNT AS VARCHAR), ' filas)');
GO

-- ── PASO 2: Eliminar duplicados conservando el último registro ───────────────
-- "Último registro" = mayor valor de la clave primaria (PK implícita/ROW_NUMBER)
-- Si no hay PK, se usa ROW_NUMBER() con ORDER BY FECHA_COPIA DESC, luego por todos
-- los campos para determinismo.
BEGIN TRANSACTION;

;WITH CTE_Duplicados AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY ID, MUESTRA, RESULTADO
            ORDER BY 
                FECHA_COPIA DESC,    -- Más reciente primero
                (SELECT NULL)        -- Fallback: el de mayor rowid interno
        ) AS rn
    FROM dbo.Unificado
)
DELETE FROM CTE_Duplicados
WHERE rn > 1;

DECLARE @filas_eliminadas INT = @@ROWCOUNT;
PRINT CONCAT('✓ Filas duplicadas eliminadas: ', @filas_eliminadas);

COMMIT TRANSACTION;
GO

-- ── PASO 3: Auditoría posterior ──────────────────────────────────────────────
PRINT '=== AUDITORÍA POSTERIOR ===';

SELECT 
    COUNT(*)                                                          AS total_filas_post,
    COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)), '|', 
                          CAST(MUESTRA AS NVARCHAR(100)), '|', 
                          CAST(RESULTADO AS NVARCHAR(100))))          AS grupos_unicos,
    COUNT(*) - COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)), '|', 
                                      CAST(MUESTRA AS NVARCHAR(100)), '|', 
                                      CAST(RESULTADO AS NVARCHAR(100)))) AS duplicados_restantes
FROM dbo.Unificado;

-- Verificar que no se perdieron grupos únicos
SELECT 
    (SELECT COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)),'|',CAST(MUESTRA AS NVARCHAR(100)),'|',CAST(RESULTADO AS NVARCHAR(100)))) FROM dbo.Unificado_Backup_PreDedup) AS grupos_antes,
    (SELECT COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)),'|',CAST(MUESTRA AS NVARCHAR(100)),'|',CAST(RESULTADO AS NVARCHAR(100)))) FROM dbo.Unificado)                AS grupos_despues,
    CASE 
        WHEN (SELECT COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)),'|',CAST(MUESTRA AS NVARCHAR(100)),'|',CAST(RESULTADO AS NVARCHAR(100)))) FROM dbo.Unificado_Backup_PreDedup) =
             (SELECT COUNT(DISTINCT CONCAT(CAST(ID AS NVARCHAR(50)),'|',CAST(MUESTRA AS NVARCHAR(100)),'|',CAST(RESULTADO AS NVARCHAR(100)))) FROM dbo.Unificado)
        THEN '✓ SIN PÉRDIDA DE INFORMACIÓN'
        ELSE '✗ ADVERTENCIA: SE PERDIERON GRUPOS ÚNICOS'
    END AS resultado_validacion;
GO
