USE MiuulRetailSource;
GO

CREATE OR ALTER VIEW dbo.vw_DimDate
AS
WITH DateLimits AS
(
    SELECT
        MIN(DateValue) AS MinDate,
        MAX(DateValue) AS MaxDate
    FROM
    (
        SELECT MIN(SaleDate) AS DateValue
        FROM dbo.FactSales

        UNION ALL

        SELECT MAX(SaleDate)
        FROM dbo.FactSales

        UNION ALL

        SELECT MIN(ReturnDate)
        FROM dbo.FactReturns

        UNION ALL

        SELECT MAX(ReturnDate)
        FROM dbo.FactReturns
    ) D
)
SELECT
    CONVERT(
        INT,
        CONVERT(CHAR(8), X.[Date], 112)
    ) AS DateKey,

    X.[Date],

    YEAR(X.[Date]) AS [Year],

    DATEPART(QUARTER, X.[Date]) AS QuarterNo,

    MONTH(X.[Date]) AS MonthNo,

    DATENAME(MONTH, X.[Date]) AS MonthName,

    DAY(X.[Date]) AS DayNo,

    DATEPART(ISO_WEEK, X.[Date]) AS WeekNo,

    CONVERT(CHAR(7), X.[Date], 120) AS YearMonth

FROM DateLimits L

CROSS APPLY GENERATE_SERIES
(
    0,
    DATEDIFF(DAY, L.MinDate, L.MaxDate),
    1
) G

CROSS APPLY
(
    SELECT
        CAST(
            DATEADD(DAY, G.value, L.MinDate)
            AS DATE
        ) AS [Date]
) X

WHERE L.MinDate IS NOT NULL;
GO

-- KONTROL

SELECT
    COUNT(*) AS Row_Count,
    MIN([Date]) AS MinDate,
    MAX([Date]) AS MaxDate
FROM dbo.vw_DimDate;

SELECT TOP (10) *
FROM dbo.vw_DimDate
ORDER BY [Date];
