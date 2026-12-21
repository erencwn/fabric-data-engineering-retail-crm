/*
    usp_ETL_SyncSourceConfig

    Veritabanında olup dbo.ETL_SourceConfig'de olmayan tabloları config'e ekliyor.
    04 numaralı DDL trigger sadece kurulduktan sonra açılan tabloları yakalıyor,
    daha önce açılmış tablolar için bunu çalıştırıyorum.

    - @PreviewOnly = 1 verilirse hiçbir şey eklemeden sadece listeyi gösteriyor.
    - Varsayılan olarak pasif ekliyor (IsActive = 0), kontrol edip sonra açıyorum.
    - Mevcut düzene uyuyor: TargetTable = bronze_<Tablo>, LoadType = FULL,
      LoadOrder en sondan devam ediyor.
    - ETL_ ile başlayan tablolar (config, log vs.) ve sysdiagrams atlanıyor.
    - vw_ üzerinden yüklenen tablolar da atlanıyor (DimDate -> vw_DimDate gibi),
      yoksa aynı bronze tablosu iki farklı satırdan yazılırdı.

    KeyColumn'u 02 numaralı trigger dolduruyor.
*/

USE MiuulRetailSource;
GO

CREATE OR ALTER PROCEDURE dbo.usp_ETL_SyncSourceConfig
    @IsActive    bit = 0,
    @PreviewOnly bit = 0
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Eksik TABLE (SourceSchema sysname, SourceTable sysname);

    INSERT INTO @Eksik (SourceSchema, SourceTable)
    SELECT s.name, t.name
    FROM sys.tables t
    JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE t.is_ms_shipped = 0
      AND t.name NOT LIKE 'ETL[_]%'
      AND t.name <> 'sysdiagrams'
      AND NOT EXISTS (SELECT 1
                      FROM dbo.ETL_SourceConfig c
                      WHERE c.SourceSchema = s.name
                        AND c.SourceTable IN (t.name, 'vw_' + t.name));

    IF @PreviewOnly = 1
    BEGIN
        SELECT SourceSchema, SourceTable
        FROM @Eksik
        ORDER BY SourceSchema, SourceTable;
        RETURN;
    END;

    DECLARE @MaxOrder int = (SELECT ISNULL(MAX(LoadOrder), 0) FROM dbo.ETL_SourceConfig);

    INSERT INTO dbo.ETL_SourceConfig (SourceSchema, SourceTable, TargetTable, LoadType, LoadOrder, IsActive)
    SELECT SourceSchema,
           SourceTable,
           'bronze_' + SourceTable,
           'FULL',
           @MaxOrder + ROW_NUMBER() OVER (ORDER BY SourceSchema, SourceTable),
           @IsActive
    FROM @Eksik;

    -- Ne eklendiğini görelim
    SELECT ConfigID, SourceSchema, SourceTable, TargetTable, LoadOrder, IsActive, KeyColumn
    FROM dbo.ETL_SourceConfig
    WHERE LoadOrder > @MaxOrder
    ORDER BY LoadOrder;
END;
GO

/*
-- Config'de olmayan tabloları sadece listele
EXEC dbo.usp_ETL_SyncSourceConfig @PreviewOnly = 1;

-- Listede sorun yoksa ekle (pasif)
EXEC dbo.usp_ETL_SyncSourceConfig;

-- Direkt aktif eklemek istersen
EXEC dbo.usp_ETL_SyncSourceConfig @IsActive = 1;
*/
