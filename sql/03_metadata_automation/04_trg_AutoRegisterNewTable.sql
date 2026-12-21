/*
    trg_AutoRegisterNewTable

    Veritabanı seviyesinde DDL trigger. CREATE TABLE çalıştığı an devreye giriyor
    ve yeni tabloyu dbo.ETL_SourceConfig'e pasif olarak (IsActive = 0) yazıyor.
    KeyColumn'u 02 numaralı trigger dolduruyor.
    SSMS'te Programmability > Database Triggers altında görünüyor.

    Dikkat edilecekler:
    - Bu trigger hata verirse CREATE TABLE da geri alınıyor, tablo hiç oluşmuyor.
      Config'e ileride yeni bir NOT NULL kolon eklenirse buradaki INSERT'e de eklenmeli.
    - PK, CREATE TABLE içinde değil de sonradan ALTER TABLE ile eklenirse trigger
      o an PK'yı göremiyor ve ilk kolonu yazıyor. O satırın KeyColumn'unu NULL'a
      çekmek yeterli, 02 numaralı trigger tekrar hesaplıyor.
    - İstisnalar 03 numaralı procedure ile aynı tutuldu (ETL_*, sysdiagrams, vw_ ile yüklenenler).
*/

USE MiuulRetailSource;
GO

CREATE OR ALTER TRIGGER trg_AutoRegisterNewTable
ON DATABASE
FOR CREATE_TABLE
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @ev     xml     = EVENTDATA();
    DECLARE @schema sysname = @ev.value('(/EVENT_INSTANCE/SchemaName)[1]', 'sysname');
    DECLARE @table  sysname = @ev.value('(/EVENT_INSTANCE/ObjectName)[1]', 'sysname');

    IF @table LIKE 'ETL[_]%' OR @table = 'sysdiagrams' RETURN;

    IF NOT EXISTS (SELECT 1
                   FROM dbo.ETL_SourceConfig
                   WHERE SourceSchema = @schema
                     AND SourceTable IN (@table, 'vw_' + @table))
    BEGIN
        INSERT INTO dbo.ETL_SourceConfig (SourceSchema, SourceTable, TargetTable, LoadType, LoadOrder, IsActive)
        SELECT @schema, @table, 'bronze_' + @table, 'FULL', ISNULL(MAX(LoadOrder), 0) + 1, 0
        FROM dbo.ETL_SourceConfig;
    END;
END;
GO

/*
-- Test
CREATE TABLE dbo.Test_Trigger (TestID int PRIMARY KEY, Ad nvarchar(50));

SELECT * FROM dbo.ETL_SourceConfig WHERE SourceTable = 'Test_Trigger';
-- beklenen: TargetTable = bronze_Test_Trigger, LoadType = FULL, IsActive = 0, KeyColumn = TestID

DROP TABLE dbo.Test_Trigger;
DELETE FROM dbo.ETL_SourceConfig WHERE SourceTable = 'Test_Trigger';

-- Geçici olarak kapatıp açmak için
DISABLE TRIGGER trg_AutoRegisterNewTable ON DATABASE;
ENABLE  TRIGGER trg_AutoRegisterNewTable ON DATABASE;
*/
