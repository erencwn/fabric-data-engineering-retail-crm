/*
    ETL_SourceConfig - KeyColumn kolonu

    Eğitimde oluşturduğumuz dbo.ETL_SourceConfig tablosunda (sql/01_source_tables/04_ETL_SourceConfig.sql)
    KeyColumn yoktu. Tablonun birincil anahtarını metadata'da da tutmak istediğim için sonradan ekledim.
    Kolonu 02 numaralı trigger dolduruyor, elle girmeye gerek yok.

    Script tekrar çalıştırılabilir, kolon varsa bir şey yapmıyor.
*/
USE MiuulRetailSource;
GO

IF COL_LENGTH('dbo.ETL_SourceConfig', 'KeyColumn') IS NULL
BEGIN
    ALTER TABLE dbo.ETL_SourceConfig
        ADD KeyColumn SYSNAME NULL;
END;
GO

-- Kontrol
SELECT ConfigID, SourceSchema, SourceTable, TargetTable, LoadType, LoadOrder, IsActive, KeyColumn
FROM dbo.ETL_SourceConfig
ORDER BY LoadOrder;
