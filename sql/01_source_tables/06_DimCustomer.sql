USE MiuulRetailSource;
GO

IF OBJECT_ID('dbo.DimCustomer', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.DimCustomer
    (
        CustomerID       INT NOT NULL PRIMARY KEY,
        CustomerName     NVARCHAR(100) NOT NULL,
        City             NVARCHAR(50) NOT NULL,
        Segment          NVARCHAR(30) NOT NULL,
        RegistrationDate DATE NOT NULL
    );
END;
GO

;WITH Digits AS
(
    SELECT N
    FROM (VALUES
        (0),(1),(2),(3),(4),
        (5),(6),(7),(8),(9)
    ) D(N)
),
Numbers AS
(
    SELECT A.N * 10 + B.N + 1 AS N
    FROM Digits A
    CROSS JOIN Digits B
)
INSERT INTO dbo.DimCustomer
(
    CustomerID, CustomerName, City,
    Segment, RegistrationDate
)
SELECT
    N,
    CONCAT(N'Müşteri ', RIGHT('000' + CAST(N AS VARCHAR(3)), 3)),

    CASE N % 10
        WHEN 0 THEN N'Ankara'
        WHEN 1 THEN N'İstanbul'
        WHEN 2 THEN N'İzmir'
        WHEN 3 THEN N'Bursa'
        WHEN 4 THEN N'Antalya'
        WHEN 5 THEN N'Adana'
        WHEN 6 THEN N'Konya'
        WHEN 7 THEN N'Eskişehir'
        WHEN 8 THEN N'Gaziantep'
        ELSE N'Samsun'
    END,

    CASE
        WHEN N % 5 = 0 THEN N'Premium'
        WHEN N % 5 IN (1,2) THEN N'Loyal'
        ELSE N'Standard'
    END,

    DATEADD(DAY, N % 365, CONVERT(DATE, '20240101',112))
FROM Numbers
WHERE NOT EXISTS
(
    SELECT 1
    FROM dbo.DimCustomer C
    WHERE C.CustomerID = Numbers.N
);
GO

SELECT COUNT(*) AS Row_Count
FROM dbo.DimCustomer;
