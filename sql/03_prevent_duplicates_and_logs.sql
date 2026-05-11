-- ============================================================
-- Script 03: Prevenir duplicados futuros con UNIQUE FILTERED INDEX
-- PI Data Engineer Challenge 2026
-- ============================================================
-- Estrategia: Índice único filtrado + stored procedure de upsert
-- para que el proceso ETL nunca genere duplicados en el futuro.
-- ============================================================

USE Testing_ETL;
GO

-- ── PASO 1: Crear índice único sobre (ID, MUESTRA, RESULTADO) ───────────────
-- Esto garantiza a nivel de base de datos que no puede haber duplicados
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes 
    WHERE name = 'UX_Unificado_ID_Muestra_Resultado'
    AND object_id = OBJECT_ID('dbo.Unificado')
)
BEGIN
    CREATE UNIQUE INDEX UX_Unificado_ID_Muestra_Resultado
        ON dbo.Unificado (ID, MUESTRA, RESULTADO)
        WITH (IGNORE_DUP_KEY = OFF);  -- OFF = falla explícitamente para debugging

    PRINT '✓ Índice único UX_Unificado_ID_Muestra_Resultado creado';
END
ELSE
    PRINT '→ Índice único ya existe, omitiendo.';
GO

-- ── PASO 2: Tabla de logs ETL ────────────────────────────────────────────────
IF OBJECT_ID('dbo.ETL_Logs', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.ETL_Logs (
        log_id          INT IDENTITY(1,1) PRIMARY KEY,
        fecha_ejecucion DATETIME2       NOT NULL DEFAULT GETDATE(),
        instancia_db    NVARCHAR(256)   NOT NULL DEFAULT @@SERVERNAME,
        nombre_base     NVARCHAR(128)   NOT NULL DEFAULT DB_NAME(),
        proceso         NVARCHAR(256)   NOT NULL,
        archivo_origen  NVARCHAR(512)   NULL,
        filas_leidas    INT             NOT NULL DEFAULT 0,
        filas_insertadas INT            NOT NULL DEFAULT 0,
        filas_actualizadas INT          NOT NULL DEFAULT 0,
        filas_duplicadas_omitidas INT   NOT NULL DEFAULT 0,
        filas_eliminadas_dedup INT      NOT NULL DEFAULT 0,
        estado          NVARCHAR(20)    NOT NULL DEFAULT 'INICIADO',  -- INICIADO / OK / ERROR
        mensaje         NVARCHAR(MAX)   NULL,
        duracion_segundos DECIMAL(10,3) NULL
    );
    PRINT '✓ Tabla dbo.ETL_Logs creada';
END
ELSE
    PRINT '→ Tabla ETL_Logs ya existe.';
GO

-- ── PASO 3: Stored Procedure de UPSERT (Merge) ──────────────────────────────
-- Recibe filas desde el proceso ETL y aplica lógica:
--   - Si (ID, MUESTRA, RESULTADO) ya existe → UPDATE con FECHA_COPIA del nuevo
--   - Si no existe → INSERT
-- Esto preserva el "último registro" y nunca genera duplicados.
CREATE OR ALTER PROCEDURE dbo.usp_UpsertUnificado
    @ID         NVARCHAR(100),
    @MUESTRA    NVARCHAR(100),
    @RESULTADO  NVARCHAR(100),
    @FECHA_COPIA DATETIME2 = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @FECHA_COPIA IS NULL
        SET @FECHA_COPIA = GETDATE();

    MERGE dbo.Unificado AS target
    USING (SELECT @ID AS ID, @MUESTRA AS MUESTRA, @RESULTADO AS RESULTADO, @FECHA_COPIA AS FECHA_COPIA) AS source
        ON target.ID = source.ID 
       AND target.MUESTRA = source.MUESTRA 
       AND target.RESULTADO = source.RESULTADO
    WHEN MATCHED THEN
        UPDATE SET target.FECHA_COPIA = source.FECHA_COPIA
    WHEN NOT MATCHED THEN
        INSERT (ID, MUESTRA, RESULTADO, FECHA_COPIA)
        VALUES (source.ID, source.MUESTRA, source.RESULTADO, source.FECHA_COPIA);
END;
GO

-- ── PASO 4: Stored Procedure de BULK UPSERT desde tabla staging ─────────────
CREATE OR ALTER PROCEDURE dbo.usp_BulkUpsertFromStaging
    @fecha_ejecucion DATETIME2 = NULL
AS
BEGIN
    SET NOCOUNT ON;
    
    IF @fecha_ejecucion IS NULL
        SET @fecha_ejecucion = GETDATE();

    DECLARE @log_id INT;
    DECLARE @inicio DATETIME2 = GETDATE();
    DECLARE @filas_leidas INT = 0;
    DECLARE @filas_insertadas INT = 0;
    DECLARE @filas_actualizadas INT = 0;
    DECLARE @filas_dup INT = 0;
    DECLARE @action_counts TABLE ([action] NVARCHAR(10));

    -- Log inicio
    INSERT INTO dbo.ETL_Logs (proceso, estado, mensaje)
    VALUES ('usp_BulkUpsertFromStaging', 'INICIADO', 'Proceso bulk upsert iniciado');
    SET @log_id = SCOPE_IDENTITY();

    BEGIN TRY
        -- Contar filas en staging
        SELECT @filas_leidas = COUNT(*) FROM dbo.Staging_NuevasFilas;

        -- Merge masivo desde staging
        MERGE dbo.Unificado AS target
        USING (
            -- Staging ya viene sin duplicados internos (se resuelve en Python/PySpark)
            SELECT ID, MUESTRA, RESULTADO, @fecha_ejecucion AS FECHA_COPIA
            FROM dbo.Staging_NuevasFilas
        ) AS source
            ON target.ID = source.ID 
           AND target.MUESTRA = source.MUESTRA 
           AND target.RESULTADO = source.RESULTADO
        WHEN MATCHED THEN
            UPDATE SET target.FECHA_COPIA = source.FECHA_COPIA
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (ID, MUESTRA, RESULTADO, FECHA_COPIA)
            VALUES (source.ID, source.MUESTRA, source.RESULTADO, source.FECHA_COPIA)
        OUTPUT $action INTO @action_counts;

        -- Calcular conteos desde @action_counts
        SELECT @filas_insertadas  = COUNT(*) FROM @action_counts WHERE [action] = 'INSERT';
        SELECT @filas_actualizadas = COUNT(*) FROM @action_counts WHERE [action] = 'UPDATE';

        -- Actualizar log con resultado
        UPDATE dbo.ETL_Logs SET
            filas_leidas         = @filas_leidas,
            filas_insertadas     = @filas_insertadas,
            filas_actualizadas   = @filas_actualizadas,
            estado               = 'OK',
            mensaje              = CONCAT('Proceso completado. Leídas: ', @filas_leidas),
            duracion_segundos    = DATEDIFF(MILLISECOND, @inicio, GETDATE()) / 1000.0
        WHERE log_id = @log_id;

    END TRY
    BEGIN CATCH
        UPDATE dbo.ETL_Logs SET
            estado  = 'ERROR',
            mensaje = CONCAT('ERROR: ', ERROR_MESSAGE(), ' | Línea: ', ERROR_LINE())
        WHERE log_id = @log_id;

        THROW;
    END CATCH
END;
GO

PRINT '✓ Stored procedures creados exitosamente';
GO
