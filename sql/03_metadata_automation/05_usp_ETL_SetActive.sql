/*
    usp_ETL_SetActive

    dbo.ETL_SourceConfig'te bir tablonun IsActive değerini tablo adıyla açıp kapatıyor.
    Yeni tablolar config'e pasif düştüğü için, kontrol ettikten sonra bununla açıyorum.

    - Tablo adını vermek yeterli, varsayılan olarak aktif yapıyor.
    - İkinci parametre 0 verilirse pasife çekiyor.
    - View üzerinden yüklenen tablolarda kısa ad da çalışıyor ('DimDate' -> vw_DimDate).
    - Bulamazsa hata veriyor, bulursa güncel satırı gösteriyor.
    - SourceTable değişmediği için 02 numaralı trigger KeyColumn'a dokunmuyor.
*/

USE MiuulRetailSource;
GO

CREATE OR ALTER PROCEDURE dbo.usp_ETL_SetActive
    @TableName  sysname,
    @IsActive   bit     = 1,
    @SchemaName sysname = 'dbo'
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dbo.ETL_SourceConfig
    SET IsActive = @IsActive
    WHERE SourceSchema = @SchemaName
      AND SourceTable IN (@TableName, 'vw_' + @TableName);

    IF @@ROWCOUNT = 0
    BEGIN
        RAISERROR(N'ETL_SourceConfig içinde "%s.%s" bulunamadı.', 16, 1, @SchemaName, @TableName);
        RETURN;
    END;

    SELECT ConfigID, SourceSchema, SourceTable, TargetTable, LoadOrder, IsActive, KeyColumn
    FROM dbo.ETL_SourceConfig
    WHERE SourceSchema = @SchemaName
      AND SourceTable IN (@TableName, 'vw_' + @TableName);
END;
GO

/*
EXEC dbo.usp_ETL_SetActive 'DimCustomer';        -- aktif yap
EXEC dbo.usp_ETL_SetActive 'DimCustomer', 0;     -- pasife çek
EXEC dbo.usp_ETL_SetActive 'DimDate';            -- vw_DimDate satırını buluyor

-- Config'in son hali
SELECT * FROM dbo.ETL_SourceConfig ORDER BY LoadOrder;
*/
