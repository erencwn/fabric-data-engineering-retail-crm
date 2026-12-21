USE MiuulRetailSource;
GO

IF OBJECT_ID('dbo.DimStore', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.DimStore
    (
        StoreID     INT NOT NULL PRIMARY KEY,
        StoreName   NVARCHAR(100) NOT NULL,
        Region      NVARCHAR(50) NOT NULL,
        City        NVARCHAR(50) NOT NULL,
        OpeningDate DATE NOT NULL
    );
END;
GO

INSERT INTO dbo.DimStore
(
    StoreID, StoreName, Region, City, OpeningDate
)
SELECT
    V.StoreID, V.StoreName, V.Region,
    V.City, CONVERT(DATE, V.OpeningDate, 112)
FROM
(
    VALUES
    (1,N'Ankara Kızılay',N'İç Anadolu',N'Ankara','20230101'),
    (2,N'İstanbul Kadıköy',N'Marmara',N'İstanbul','20230201'),
    (3,N'İzmir Konak',N'Ege',N'İzmir','20230301'),
    (4,N'Bursa Nilüfer',N'Marmara',N'Bursa','20230401'),
    (5,N'Antalya Muratpaşa',N'Akdeniz',N'Antalya','20230501'),
    (6,N'Adana Seyhan',N'Akdeniz',N'Adana','20230601'),
    (7,N'Konya Selçuklu',N'İç Anadolu',N'Konya','20230701'),
    (8,N'Eskişehir Tepebaşı',N'İç Anadolu',N'Eskişehir','20230801'),
    (9,N'Gaziantep Şehitkamil',N'Güneydoğu Anadolu',N'Gaziantep','20230901'),
    (10,N'Samsun Atakum',N'Karadeniz',N'Samsun','20231001')
) V(StoreID, StoreName, Region, City, OpeningDate)
WHERE NOT EXISTS
(
    SELECT 1 FROM dbo.DimStore S
    WHERE S.StoreID = V.StoreID
);
GO

SELECT COUNT(*) AS Row_Count
FROM dbo.DimStore;
