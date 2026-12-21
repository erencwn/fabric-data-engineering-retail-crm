USE MiuulRetailSource;
GO

IF OBJECT_ID('dbo.ETL_SourceConfig', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.ETL_SourceConfig
    (
        ConfigID      INT IDENTITY(1,1) PRIMARY KEY,
        SourceSchema  SYSNAME NOT NULL,
        SourceTable   SYSNAME NOT NULL,
        TargetTable   SYSNAME NOT NULL,
        LoadType      VARCHAR(20) NOT NULL,
        LoadOrder     INT NOT NULL,
        IsActive      BIT NOT NULL DEFAULT 1
    );
END;
GO

-- METADATA KAYITLARI

INSERT INTO dbo.ETL_SourceConfig
(
    SourceSchema,
    SourceTable,
    TargetTable,
    LoadType,
    LoadOrder,
    IsActive
)
SELECT
    V.SourceSchema,
    V.SourceTable,
    V.TargetTable,
    V.LoadType,
    V.LoadOrder,
    V.IsActive
FROM
(
    VALUES
    ('dbo', 'FactSales',
     'bronze_FactSales', 'FULL', 1, 1),

    ('dbo', 'FactReturns',
     'bronze_FactReturns', 'FULL', 2, 1),

    ('dbo', 'vw_DimDate',
     'bronze_DimDate', 'FULL', 3, 1)
) V
(
    SourceSchema,
    SourceTable,
    TargetTable,
    LoadType,
    LoadOrder,
    IsActive
)
WHERE NOT EXISTS
(
    SELECT 1
    FROM dbo.ETL_SourceConfig C
    WHERE C.SourceSchema = V.SourceSchema
      AND C.SourceTable = V.SourceTable
      AND C.TargetTable = V.TargetTable
);
GO

SELECT *
FROM dbo.ETL_SourceConfig
ORDER BY LoadOrder;
