USE MiuulRetailSource;
GO

IF OBJECT_ID('dbo.DimProduct', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.DimProduct
    (
        ProductID     INT NOT NULL PRIMARY KEY,
        ProductName   NVARCHAR(100) NOT NULL,
        CategoryName  NVARCHAR(50) NOT NULL,
        BrandName     NVARCHAR(50) NOT NULL,
        UnitCost      DECIMAL(18,2) NOT NULL
    );
END;
GO

INSERT INTO dbo.DimProduct
(
    ProductID, ProductName, CategoryName,
    BrandName, UnitCost
)
SELECT
    V.ProductID, V.ProductName, V.CategoryName,
    V.BrandName, V.UnitCost
FROM
(
    VALUES
    (1,N'Bluetooth Kulaklık',N'Elektronik',N'TechPro',75),
    (2,N'Kablosuz Mouse',N'Elektronik',N'TechPro',45),
    (3,N'USB Bellek',N'Elektronik',N'DataMax',35),
    (4,N'Şarj Adaptörü',N'Elektronik',N'TechPro',50),
    (5,N'Telefon Kılıfı',N'Elektronik',N'MobileX',30),

    (6,N'Termos',N'Ev ve Yaşam',N'HomeLife',55),
    (7,N'Mutfak Tartısı',N'Ev ve Yaşam',N'HomeLife',60),
    (8,N'Masa Lambası',N'Ev ve Yaşam',N'Bright',65),
    (9,N'Saklama Kabı',N'Ev ve Yaşam',N'HomeLife',35),
    (10,N'Bardak Seti',N'Ev ve Yaşam',N'HomeLife',40),

    (11,N'Tişört',N'Giyim',N'UrbanWear',45),
    (12,N'Sweatshirt',N'Giyim',N'UrbanWear',75),
    (13,N'Şapka',N'Giyim',N'Street',30),
    (14,N'Çorap Seti',N'Giyim',N'UrbanWear',25),
    (15,N'Spor Çanta',N'Giyim',N'Street',70),

    (16,N'Yoga Matı',N'Spor',N'FitLife',65),
    (17,N'Pilates Bandı',N'Spor',N'FitLife',30),
    (18,N'Suluk',N'Spor',N'FitLife',35),
    (19,N'Atlama İpi',N'Spor',N'FitLife',25),
    (20,N'Spor Havlusu',N'Spor',N'FitLife',30),

    (21,N'Defter',N'Kırtasiye',N'OfficePlus',25),
    (22,N'Kalem Seti',N'Kırtasiye',N'OfficePlus',35),
    (23,N'Ajanda',N'Kırtasiye',N'OfficePlus',40),
    (24,N'Masa Organizeri',N'Kırtasiye',N'OfficePlus',50),
    (25,N'Not Kağıdı',N'Kırtasiye',N'OfficePlus',20)
) V
(
    ProductID, ProductName, CategoryName,
    BrandName, UnitCost
)
WHERE NOT EXISTS
(
    SELECT 1 FROM dbo.DimProduct D
    WHERE D.ProductID = V.ProductID
);
GO

SELECT COUNT(*) AS Row_Count
FROM dbo.DimProduct;
