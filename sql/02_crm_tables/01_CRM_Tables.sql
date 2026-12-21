USE MiuulRetailSource;
GO

-- Mevcut CRM tablolarini koru
IF OBJECT_ID('dbo.CRM_Lead', 'U') IS NOT NULL
 OR OBJECT_ID('dbo.CRM_Opportunity', 'U') IS NOT NULL
 OR OBJECT_ID('dbo.CRM_Activity', 'U') IS NOT NULL
BEGIN
    THROW 51000,
      'CRM tablolari zaten var. Script durduruldu.',
      1;
END;
GO

CREATE TABLE dbo.CRM_Lead (
    LeadID INT NOT NULL PRIMARY KEY,
    CustomerID INT NULL,
    LeadName NVARCHAR(150),
    LeadSource NVARCHAR(30),
    LeadDate DATE,
    LeadStatus NVARCHAR(20)
);

CREATE TABLE dbo.CRM_Opportunity (
    OpportunityID INT NOT NULL PRIMARY KEY,
    LeadID INT NOT NULL,
    CustomerID INT NOT NULL,
    CreatedDate DATE,
    ExpectedAmount DECIMAL(18,2),
    OpportunityStatus NVARCHAR(20),
    OrderID BIGINT NULL,
    ClosedDate DATE NULL
);

CREATE TABLE dbo.CRM_Activity (
    ActivityID INT NOT NULL PRIMARY KEY,
    CustomerID INT NOT NULL,
    ActivityDate DATE,
    ActivityType NVARCHAR(30),
    ActivityResult NVARCHAR(30)
);
GO

-- 1. Mevcut musterilerden donusmus Lead olustur
;WITH Customers AS (
    SELECT
        ROW_NUMBER() OVER (
            ORDER BY c.CustomerID
        ) AS RN,
        c.CustomerID,
        c.CustomerName,
        COALESCE(
            MIN(CAST(s.SaleDate AS DATE)),
            CAST('2025-01-10' AS DATE)
        ) AS FirstSaleDate
    FROM dbo.DimCustomer c
    LEFT JOIN dbo.FactSales s
        ON s.CustomerID = c.CustomerID
    GROUP BY c.CustomerID, c.CustomerName
)
INSERT INTO dbo.CRM_Lead
SELECT
    RN,
    CustomerID,
    CustomerName,
    CASE RN % 4
        WHEN 0 THEN 'Website'
        WHEN 1 THEN 'Social Media'
        WHEN 2 THEN 'Referral'
        ELSE 'Call Center'
    END,
    CASE
        WHEN DATEADD(DAY, -7, FirstSaleDate)
             < '2025-01-01'
        THEN CAST('2025-01-01' AS DATE)
        ELSE DATEADD(DAY, -7, FirstSaleDate)
    END,
    'Converted'
FROM Customers;

-- 2. Henuz donusmemis 50 Lead ekle
DECLARE @MaxLeadID INT =
    (SELECT MAX(LeadID) FROM dbo.CRM_Lead);

;WITH N AS (
    SELECT TOP (50)
        ROW_NUMBER() OVER (
            ORDER BY object_id
        ) AS RN
    FROM sys.all_objects
)
INSERT INTO dbo.CRM_Lead
SELECT
    @MaxLeadID + RN,
    NULL,
    CONCAT('Potential Lead ', RN),
    CASE RN % 4
        WHEN 0 THEN 'Website'
        WHEN 1 THEN 'Social Media'
        WHEN 2 THEN 'Referral'
        ELSE 'Call Center'
    END,
    DATEADD(DAY, -RN, '2026-10-13'),
    CASE WHEN RN % 2 = 0
         THEN 'Open'
         ELSE 'Lost'
    END
FROM N;

-- 3. Siparislerin yarisindan kazanilmis
-- CRM firsatlari olustur
;WITH Orders AS (
    SELECT
        OrderID,
        MIN(CustomerID) AS CustomerID,
        MIN(CAST(SaleDate AS DATE)) AS SaleDate,
        SUM(SalesAmount) AS SalesAmount
    FROM dbo.FactSales
    GROUP BY OrderID
),
Ordered AS (
    SELECT
        ROW_NUMBER() OVER (
            ORDER BY OrderID
        ) AS RN,
        *
    FROM Orders
)
INSERT INTO dbo.CRM_Opportunity
SELECT
    o.RN,
    l.LeadID,
    o.CustomerID,
    CASE
        WHEN DATEADD(DAY, -5, o.SaleDate)
             < '2025-01-01'
        THEN CAST('2025-01-01' AS DATE)
        ELSE DATEADD(DAY, -5, o.SaleDate)
    END,
    CAST(o.SalesAmount * 1.10 AS DECIMAL(18,2)),
    'Won',
    o.OrderID,
    o.SaleDate
FROM Ordered o
INNER JOIN dbo.CRM_Lead l
    ON l.CustomerID = o.CustomerID
WHERE o.RN % 2 = 0;

-- 4. 80 adet acik/kaybedilmis firsat
DECLARE @MaxOpportunityID INT =
    (SELECT MAX(OpportunityID)
     FROM dbo.CRM_Opportunity);

;WITH Customers AS (
    SELECT TOP (80)
        ROW_NUMBER() OVER (
            ORDER BY CustomerID
        ) AS RN,
        CustomerID
    FROM dbo.DimCustomer
)
INSERT INTO dbo.CRM_Opportunity
SELECT
    @MaxOpportunityID + c.RN,
    l.LeadID,
    c.CustomerID,
    DATEADD(DAY, -c.RN, '2026-10-13'),
    CAST(2500 + c.RN * 50 AS DECIMAL(18,2)),
    CASE
        WHEN c.RN % 2 = 0 THEN 'Lost'
        ELSE 'Open'
    END,
    NULL,
    CASE
        WHEN c.RN % 2 = 0
        THEN DATEADD(DAY, -c.RN, '2026-10-13')
        ELSE NULL
    END
FROM Customers c
INNER JOIN dbo.CRM_Lead l
    ON l.CustomerID = c.CustomerID;

-- 5. Musteri aktiviteleri
;WITH Customers AS (
    SELECT
        c.CustomerID,
        COALESCE(
            MIN(CAST(s.SaleDate AS DATE)),
            CAST('2025-01-10' AS DATE)
        ) AS FirstSaleDate
    FROM dbo.DimCustomer c
    LEFT JOIN dbo.FactSales s
        ON s.CustomerID = c.CustomerID
    GROUP BY c.CustomerID
)
INSERT INTO dbo.CRM_Activity
SELECT
    ROW_NUMBER() OVER (
        ORDER BY c.CustomerID, a.Seq
    ),
    c.CustomerID,
    c.FirstSaleDate,
    a.ActivityType,
    CASE WHEN a.Seq = 1
         THEN 'Completed'
         ELSE 'Follow Up'
    END
FROM Customers c
CROSS JOIN (
    VALUES
        (1, 'Call'),
        (2, 'Email')
) a (Seq, ActivityType);

-- 6. Kaynak kontrolleri
SELECT 'CRM_Lead' AS TableName,
       COUNT(*) AS Row_Count
FROM dbo.CRM_Lead

UNION ALL

SELECT 'CRM_Opportunity',
       COUNT(*)
FROM dbo.CRM_Opportunity

UNION ALL

SELECT 'CRM_Activity',
       COUNT(*)
FROM dbo.CRM_Activity;


/*
Örnek scriptle oluşturduğumuz CRM kaynaklarının beklenen kontrol sonuçları:
KPI	Beklenen
Total Leads	150
Converted Leads	100
Lead Conversion %	%66,67
Total Opportunities	280
Won Opportunities	200
Lost Opportunities	40
Open Opportunities	40
Opportunity Win Rate %	%83,33
CRM Activities	200
*/
