-- ============================================================
-- Script 01: Restaurar la base de datos desde .bak
-- PI Data Engineer Challenge 2026
-- ============================================================
-- OPCIÓN A: Restaurar desde archivo .bak (SQL Server on-premise o Docker)
-- Ajustar las rutas según el entorno
-- ============================================================

USE master;
GO

-- Verificar si la base ya existe y hacer drop si es necesario
IF EXISTS (SELECT name FROM sys.databases WHERE name = 'Testing_ETL')
BEGIN
    ALTER DATABASE Testing_ETL SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE Testing_ETL;
    PRINT 'Base de datos Testing_ETL eliminada para restauración limpia.';
END
GO

-- Restaurar desde .bak
RESTORE DATABASE Testing_ETL
FROM DISK = '/var/opt/mssql/backup/Testing_ETL.bak'  -- Ruta dentro del container Docker
WITH
    MOVE 'Testing_ETL'     TO '/var/opt/mssql/data/Testing_ETL.mdf',
    MOVE 'Testing_ETL_log' TO '/var/opt/mssql/data/Testing_ETL_log.ldf',
    REPLACE,
    STATS = 10;
GO

PRINT '✓ Base de datos Testing_ETL restaurada correctamente desde .bak';
GO

-- Verificar estructura de la tabla Unificado
USE Testing_ETL;
GO

SELECT 
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    IS_NULLABLE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'Unificado'
ORDER BY ORDINAL_POSITION;
GO

-- Contar registros iniciales (incluye duplicados)
SELECT 
    COUNT(*)                                    AS total_registros,
    COUNT(DISTINCT CONCAT(ID, '|', MUESTRA, '|', RESULTADO)) AS registros_unicos,
    COUNT(*) - COUNT(DISTINCT CONCAT(ID, '|', MUESTRA, '|', RESULTADO)) AS duplicados_estimados
FROM dbo.Unificado;
GO
