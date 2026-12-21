/* =============================================
   MIUUL MICROSOFT FABRIC BOOTCAMP
   Retail Sales Analytics

   Source Server  : <SQL_SERVER_INSTANCE>
   Database       : MiuulRetailSource
   Table          : dbo.FactSales

   Amaç: MSSQL -> Fabric Lakehouse
   ============================================= */

USE master;
GO

-- 1. VERITABANI OLUSTURMA

BEGIN
    CREATE DATABASE MiuulRetailSource;
END;
GO

USE MiuulRetailSource;
GO

-- 2. FACTSALES TABLOSU

IF OBJECT_ID('dbo.FactSales', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.FactSales
    (
        SalesID        INT NOT NULL PRIMARY KEY,
        OrderID        INT NOT NULL,
        SaleDate       DATE NOT NULL,
        ProductID      INT NOT NULL,
        CustomerID     INT NOT NULL,
        StoreID        INT NOT NULL,
        Quantity       INT NOT NULL,
        UnitPrice      DECIMAL(18,2) NOT NULL,
        DiscountAmount DECIMAL(18,2) NOT NULL,
        SalesAmount    DECIMAL(18,2) NOT NULL
    );
END;
GO

-- 3. ORNEK SATIS VERISI
-- Yalnizca tablo bossa veri yukler.

IF NOT EXISTS (SELECT 1 FROM dbo.FactSales)
BEGIN

    ;WITH Numbers AS
    (
        SELECT TOP (1200)
            ROW_NUMBER() OVER
            (
                ORDER BY a.object_id, b.object_id
            ) AS n
        FROM sys.all_objects a
        CROSS JOIN sys.all_objects b
    )

    INSERT INTO dbo.FactSales
    (
        SalesID,
        OrderID,
        SaleDate,
        ProductID,
        CustomerID,
        StoreID,
        Quantity,
        UnitPrice,
        DiscountAmount,
        SalesAmount
    )

    SELECT
        CAST(n AS INT) AS SalesID,

        10001 + O.OrderIndex AS OrderID,

        DATEADD(
            DAY,
            (O.OrderIndex * 650) / 399,
            CONVERT(DATE, '20250101', 112)
        ) AS SaleDate,

        1 + ((n * 11) % 25) AS ProductID,

        1 + ((O.OrderIndex * 17) % 100)
            AS CustomerID,

        1 + ((O.OrderIndex * 7) % 10)
            AS StoreID,

        P.Quantity,

        P.UnitPrice,

        D.DiscountAmount,

        G.GrossAmount - D.DiscountAmount
            AS SalesAmount

    FROM Numbers

    CROSS APPLY
    (
        SELECT CAST((n - 1) / 3 AS INT)
            AS OrderIndex
    ) O

    CROSS APPLY
    (
        SELECT
            CAST(1 + (n % 5) AS INT)
                AS Quantity,

            CAST(
                100 + ((n * 13) % 24) * 25
                AS DECIMAL(18,2)
            ) AS UnitPrice
    ) P

    CROSS APPLY
    (
        SELECT CAST(
            P.Quantity * P.UnitPrice
            AS DECIMAL(18,2)
        ) AS GrossAmount
    ) G

    CROSS APPLY
    (
        SELECT CAST(
            CASE
                WHEN n % 4 = 0
                THEN G.GrossAmount * 0.10
                ELSE 0
            END AS DECIMAL(18,2)
        ) AS DiscountAmount
    ) D;

END;
GO

-- 4. VERI KONTROLLERI

SELECT
    COUNT(*) AS Row_Count,
    COUNT(DISTINCT OrderID) AS Order_Count,
    COUNT(DISTINCT ProductID) AS Product_Count,
    COUNT(DISTINCT CustomerID) AS Customer_Count,
    COUNT(DISTINCT StoreID) AS Store_Count,
    MIN(SaleDate) AS First_Sale_Date,
    MAX(SaleDate) AS Last_Sale_Date,
    SUM(SalesAmount) AS TotalSalesAmount
FROM dbo.FactSales;

-- 5. ILK 10 KAYIT

SELECT TOP (10) *
FROM dbo.FactSales
ORDER BY SalesID;
