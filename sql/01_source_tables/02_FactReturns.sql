USE MiuulRetailSource;
GO

/* ==========================================
   MIUUL MICROSOFT FABRIC BOOTCAMP
   Tablo: dbo.FactReturns
   Kaynak: dbo.FactSales
   ========================================== */

-- 1. TABLO OLUSTURMA

IF OBJECT_ID('dbo.FactReturns', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.FactReturns
    (
        ReturnID       INT NOT NULL PRIMARY KEY,
        SalesID        INT NOT NULL,
        OrderID        INT NOT NULL,
        ReturnDate     DATE NOT NULL,
        ProductID      INT NOT NULL,
        CustomerID     INT NOT NULL,
        StoreID        INT NOT NULL,
        ReturnQuantity INT NOT NULL,
        ReturnAmount   DECIMAL(18,2) NOT NULL
    );
END;
GO

-- 2. ORNEK IADE VERILERINI OLUSTURMA
-- FactSales tablosundaki her 17. satis
-- hareketi icin bir iade olusturulur.

IF NOT EXISTS (SELECT 1 FROM dbo.FactReturns)
BEGIN
    INSERT INTO dbo.FactReturns
    (
        ReturnID,
        SalesID,
        OrderID,
        ReturnDate,
        ProductID,
        CustomerID,
        StoreID,
        ReturnQuantity,
        ReturnAmount
    )
    SELECT
        ROW_NUMBER() OVER (ORDER BY SalesID),
        SalesID,
        OrderID,
        DATEADD(DAY, 2, SaleDate),
        ProductID,
        CustomerID,
        StoreID,
        1,
        CAST(
            SalesAmount / NULLIF(Quantity, 0)
            AS DECIMAL(18,2)
        )
    FROM dbo.FactSales
    WHERE SalesID % 17 = 0;
END;
GO

-- 3. VERI KONTROLU

SELECT
    COUNT(*) AS Row_Count,
    COUNT(DISTINCT OrderID) AS Order_Count,
    MIN(ReturnDate) AS First_Return_Date,
    MAX(ReturnDate) AS Last_Return_Date,
    SUM(ReturnAmount) AS TotalReturnAmount
FROM dbo.FactReturns;

-- 4. ORNEK KAYITLAR

SELECT TOP (10) *
FROM dbo.FactReturns
ORDER BY ReturnID;
