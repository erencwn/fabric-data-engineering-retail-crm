/*
    trg_AutoSetKeyColumn

    dbo.ETL_SourceConfig'e yeni satır eklenince ya da bir satırın SourceTable'ı
    değişince KeyColumn'u kendisi dolduruyor.

    - Önce tablonun primary key'ine bakıyor, bileşik PK'da ilk kolonu alıyor.
    - PK yoksa (view'larda mesela) tablonun ilk kolonunu yazıyor. O durumda bir göz atmak lazım.
    - KeyColumn elle girildiyse ona dokunmuyor.
    - Bir satırın KeyColumn'u NULL'a çekilirse yeniden hesaplıyor.

    Diğer script'lerden önce kurulmalı, yoksa onların eklediği satırlarda KeyColumn boş kalır.
    Gereken: dbo.ETL_SourceConfig (01 numaralı script), SQL Server 2016 SP1+
*/

USE MiuulRetailSource;
GO

CREATE OR ALTER TRIGGER dbo.trg_AutoSetKeyColumn
ON dbo.ETL_SourceConfig
AFTER INSERT, UPDATE
AS
BEGIN
    SET NOCOUNT ON;

    -- Sadece kendi kendini tetiklemesini engelliyor.
    -- Düz TRIGGER_NESTLEVEL() kullanınca DDL trigger'dan gelen insert'lerde de
    -- çıkıp gidiyordu, KeyColumn boş kalıyordu. @@PROCID ile o sorun yok.
    IF TRIGGER_NESTLEVEL(@@PROCID) > 1 RETURN;

    -- Update'te tablo adı değiştiyse ve KeyColumn aynı komutta verilmediyse yeniden hesapla
    DECLARE @Recalc bit = 0;
    IF EXISTS (SELECT 1 FROM deleted)
       AND (UPDATE(SourceTable) OR UPDATE(SourceSchema))
       AND NOT UPDATE(KeyColumn)
        SET @Recalc = 1;

    UPDATE cfg
    SET cfg.KeyColumn = COALESCE(pk.ColName, fc.ColName)
    FROM dbo.ETL_SourceConfig cfg
    JOIN inserted i ON i.ConfigID = cfg.ConfigID
    OUTER APPLY (
        -- primary key
        SELECT TOP 1 c.name AS ColName
        FROM sys.indexes ix
        JOIN sys.index_columns ic ON ic.object_id = ix.object_id AND ic.index_id = ix.index_id
        JOIN sys.columns c        ON c.object_id = ic.object_id AND c.column_id = ic.column_id
        WHERE ix.object_id = OBJECT_ID(QUOTENAME(i.SourceSchema) + '.' + QUOTENAME(i.SourceTable))
          AND ix.is_primary_key = 1
        ORDER BY ic.key_ordinal
    ) pk
    OUTER APPLY (
        -- PK yoksa ilk kolon
        SELECT TOP 1 c.name AS ColName
        FROM sys.columns c
        WHERE c.object_id = OBJECT_ID(QUOTENAME(i.SourceSchema) + '.' + QUOTENAME(i.SourceTable))
        ORDER BY c.column_id
    ) fc
    WHERE i.KeyColumn IS NULL OR @Recalc = 1;
END;
GO

/*
-- Tablo değiştirip KeyColumn'u da elle vermek istersen aynı komutta ver, trigger dokunmaz:
UPDATE dbo.ETL_SourceConfig
SET SourceTable = 'vw_DimProduct', KeyColumn = 'ProductID'
WHERE SourceTable = 'DimProduct';

-- Yeniden hesaplatmak için NULL'a çekmek yeterli:
UPDATE dbo.ETL_SourceConfig SET KeyColumn = NULL WHERE SourceTable = 'DimStore';
*/
