# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e569f3e1-cb9e-47e3-8268-6c2c71bc8fd1",
# META       "default_lakehouse_name": "MiuulLakeHouse_Silver",
# META       "default_lakehouse_workspace_id": "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5",
# META       "known_lakehouses": [
# META         {
# META           "id": "e569f3e1-cb9e-47e3-8268-6c2c71bc8fd1"
# META         },
# META         {
# META           "id": "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # <mark># **##### dbo.bronze_FactSales to dbo.slv_FactSales**</mark>

# CELL ********************

#Work Space ve Bronze tablo tanımları ve Tablo Sayıları Gösterimi

workspace_name = "Miuul_Student_2"

source_table = (
    f"`{workspace_name}`."
    "MiuulLakeHouse_Bronze.dbo.bronze_FactSales" 
)

df_bronze = spark.table(source_table)

print("Bronze Row_Count:", df_bronze.count())
display(df_bronze.limit(15))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Silver Katmanda Tablo Mevcut mu ?
silver_table = (
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

bronze_table = (
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.slv_FactSales"
)

print(
    "Silver'da tablo var mı?",
    spark.catalog.tableExists(silver_table)
)




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Yoksa Silver Tablosunu Yarat
from pyspark.sql import functions as F

# 1. Bronze tablosunu oku
df_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_FactSales"
)

# 2. Silver dönüşümü
df_silver = (
    df_bronze
    .select(
        F.col("SalesID").cast("int").alias("SalesID"),
        F.col("OrderID").cast("int").alias("OrderID"),
        F.col("SaleDate").cast("date").alias("SaleDate"),
        F.col("ProductID").cast("int").alias("ProductID"),
        F.col("CustomerID").cast("int").alias("CustomerID"),
        F.col("StoreID").cast("int").alias("StoreID"),
        F.col("Quantity").cast("int").alias("Quantity"),
        F.col("UnitPrice").cast("decimal(18,2)").alias("UnitPrice"),
        F.col("DiscountAmount").cast("decimal(18,2)").alias("DiscountAmount"),
        F.col("SalesAmount").cast("decimal(18,2)").alias("SalesAmount")
    )
    .withColumn(
        "GrossSalesAmount",
        (F.col("Quantity") * F.col("UnitPrice"))
        .cast("decimal(18,2)")
    )
    .withColumn("SalesYear", F.year("SaleDate"))
    .withColumn("SalesMonthNo", F.month("SaleDate"))
    .withColumn("SalesQuarter", F.quarter("SaleDate"))
    .withColumn(
        "SalesYearMonth",
        F.date_format("SaleDate", "yyyy-MM")
    )
)

# 3. Yazma öncesi kayıt kontrolü
print("Bronze Row_Count:", df_bronze.count())
print("Silver Row_Count:", df_silver.count())

# 4. Silver Delta tablosunu oluştur
# DİKKAT: Silver varsayılan Lakehouse olmalı
(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_FactSales")
)

print("Silver FactSales oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Bronze kaynağının kayıtlarını kontrol et
df_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_FactSales"
)

print("Bronze kayıt sayısı:", df_bronze.count())

# Silver'da önceden oluşturduğumuz tabloyu ve kayıtlarını kontrol et
df_silver = spark.table("dbo.slv_FactSales")

print("Silver kayıt sayısı:", df_silver.count())
display(df_silver.limit(15))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Metrik Bazlı Toplamlar
df_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

display(
    df_check.agg(
        F.count("*").alias("Row_Count"),
        F.sum("SalesAmount").alias("TotalSalesAmount"),
        F.sum("GrossSalesAmount").alias("TotalGrossSalesAmount"),
        F.countDistinct("SalesID").alias("UniqueSalesCount")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_FactReturns to dbo.slv_FactReturns**</mark>

# CELL ********************


from pyspark.sql import functions as F

# Bronze iade verilerini oku
df_returns = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_FactReturns"
)

# Silver satış verilerini oku
df_sales = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

# Satış tablosundan gerekli kolonları seç
df_sales_ref = df_sales.select(
    "SalesID",
    F.col("SaleDate").alias("OriginalSaleDate"),
    F.col("Quantity").alias("SoldQuantity"),
    F.col("SalesAmount").alias("OriginalSalesAmount")
)

# İadeleri orijinal satışlarla eşleştir
df_joined = df_returns.join(
    df_sales_ref,
    on="SalesID",
    how="left"
)

print("İade kayıt sayısı:", df_joined.count())

display(df_joined.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Kayıt Eşleşme kontrolü
dq_returns = df_joined.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("ReturnID").alias(
        "UniqueReturnCount"
    ),

    F.sum(
        F.when(
            F.col("OriginalSaleDate").isNull(), 1
        ).otherwise(0)
    ).alias("MissingSalesCount"),

    F.sum(
        F.when(
            (F.col("ReturnQuantity") <= 0) |
            (F.col("ReturnQuantity") > F.col("SoldQuantity")),
            1
        ).otherwise(0)
    ).alias("InvalidQuantityCount")
)

display(dq_returns)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Silver Fact Returns Oluşturma 
dq_result = dq_returns.first()

assert dq_result["Row_Count"] == 70
assert dq_result["UniqueReturnCount"] == 70
assert dq_result["MissingSalesCount"] == 0
assert dq_result["InvalidQuantityCount"] == 0

df_silver_returns = (
    df_joined
    .select(
        F.col("ReturnID").cast("int").alias("ReturnID"),
        F.col("SalesID").cast("int").alias("SalesID"),
        F.col("OrderID").cast("int").alias("OrderID"),
        F.col("ReturnDate").cast("date").alias("ReturnDate"),
        F.col("OriginalSaleDate").cast("date"),
        F.col("ProductID").cast("int").alias("ProductID"),
        F.col("CustomerID").cast("int").alias("CustomerID"),
        F.col("StoreID").cast("int").alias("StoreID"),
        F.col("ReturnQuantity").cast("int").alias("ReturnQuantity"),
        F.col("ReturnAmount")
            .cast("decimal(18,2)").alias("ReturnAmount")
    )
    .withColumn(
        "DaysToReturn",
        F.datediff("ReturnDate", "OriginalSaleDate")
    )
    .withColumn("ReturnYear", F.year("ReturnDate"))
    .withColumn("ReturnMonthNo", F.month("ReturnDate"))
    .withColumn(
        "ReturnYearMonth",
        F.date_format("ReturnDate", "yyyy-MM")
    )
)

# Silver varsayılan Lakehouse olmalı
(
    df_silver_returns.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_FactReturns")
)

print("Silver FactReturns oluşturuldu.")




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Silver Fact Returns
df_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactReturns"
)

display(
    df_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("ReturnID").alias("UniqueReturnCount"),
        F.sum("ReturnAmount").alias("TotalReturnAmount"),
        F.min("DaysToReturn").alias("MinDaysToReturn"),
        F.max("DaysToReturn").alias("MaxDaysToReturn")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_DimProduct to dbo.slv_DimProduct**</mark>

# CELL ********************

# Bronze tablosunu okuyalım

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Bronze ürün tablosunu oku
df_product_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_DimProduct"
)

print("Bronze Row_Count:", df_product_bronze.count())

display(df_product_bronze)

df_product_bronze.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrollerini yapalım
# Silver'a yazmadan önce benzersiz ürün kimliğini, zorunlu alanları ve maliyet bilgilerini kontrol edeceğiz.

invalid_condition = (
    F.col("ProductID").isNull() |
    F.col("ProductName").isNull() |
    (F.length(F.trim("ProductName")) == 0) |
    F.col("CategoryName").isNull() |
    (F.length(F.trim("CategoryName")) == 0) |
    F.col("UnitCost").isNull() |
    (F.col("UnitCost") <= 0)
)

dq_product = df_product_bronze.agg(
    F.count("*").alias("Row_Count"),
    F.countDistinct("ProductID").alias("UniqueProductCount"),
    F.sum(
        F.when(invalid_condition, 1).otherwise(0)
    ).alias("InvalidRowCount")
)

dq_product = dq_product.withColumn(
    "DuplicateProductCount",
    F.col("Row_Count") - F.col("UniqueProductCount")
)

display(dq_product)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile veri temizleme ve standardizasyon
# Şimdi dört yeni kavramı uygulayacağız:
# Fonksiyon	Kullanım amacı
# trim()	Metnin başındaki ve sonundaki boşlukları temizleme
# upper()	Metni büyük harfe dönüştürme
# coalesce()	NULL değerler için alternatif değer kullanma
# row_number()	Ürün kimliğine göre satırları numaralandırma
dq_result = dq_product.first()

assert dq_result["Row_Count"] == 25
assert dq_result["DuplicateProductCount"] == 0
assert dq_result["InvalidRowCount"] == 0

# Veri temizleme
df_product_clean = (
    df_product_bronze
    .select(
        F.col("ProductID")
            .cast("int").alias("ProductID"),

        F.trim(F.col("ProductName"))
            .alias("ProductName"),

        F.trim(F.col("CategoryName"))
            .alias("CategoryName"),

        F.coalesce(
            F.trim(F.col("BrandName")),
            F.lit("Bilinmiyor")
        ).alias("BrandName"),

        F.col("UnitCost")
            .cast("decimal(18,2)").alias("UnitCost")
    )

    # Marka adının standart büyük harfli hali
    .withColumn(
        "BrandNameNormalized",
        F.upper(F.col("BrandName"))
    )
)

# ProductID bazında satır numarası
window_spec = (
    Window
    .partitionBy("ProductID")
    .orderBy("ProductName")
)

df_product_ranked = df_product_clean.withColumn(
    "RowNumber",
    F.row_number().over(window_spec)
)

display(df_product_ranked)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver tablosunu oluşturalım
df_product_silver = (
    df_product_ranked
    .filter(F.col("RowNumber") == 1)
    .drop("RowNumber")
)

print("Silver Row_Count:", df_product_silver.count())

# Silver varsayılan Lakehouse olmalı
(
    df_product_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimProduct")
)

print("Silver DimProduct oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver tablosunu doğrulayalım
df_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_DimProduct"
)

display(
    df_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("ProductID").alias("UniqueProductCount"),
        F.countDistinct("CategoryName").alias("CategoryCount"),
        F.countDistinct("BrandName").alias("BrandCount"),
        F.min("UnitCost").alias("MinUnitCost"),
        F.max("UnitCost").alias("MaxUnitCost")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FactSales ile referans bütünlüğünü kontrol edelim
# Bir dimension oluşturduğumuzda, fact tablosundaki ürün anahtarlarının bu dimension'da bulunup bulunmadığını da kontrol etmeliyiz.

df_sales = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

# Dimension'da karşılığı olmayan satışlar
df_missing = df_sales.join(
    df_check.select("ProductID"),
    on="ProductID",
    how="left_anti"
)

print("Eşleşmeyen satış sayısı:", df_missing.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_DimCustomer to dbo.slv_DimCustomer**</mark>

# CELL ********************

# Bronze tablosunu okuyalım

from pyspark.sql import functions as F

df_customer_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_DimCustomer"
)

print("Bronze Row_Count:", df_customer_bronze.count())

display(df_customer_bronze.limit(10))
df_customer_bronze.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrolü
# Öncelikle müşterilerin tekil olup olmadığını, zorunlu alanların doluluğunu ve segment değerlerini kontrol edeceğiz.

invalid_condition = (
    F.col("CustomerID").isNull() |
    F.col("CustomerName").isNull() |
    (F.length(F.trim("CustomerName")) == 0) |
    F.col("City").isNull() |
    (F.length(F.trim("City")) == 0) |
    F.col("Segment").isNull() |
    (
        ~F.lower(F.trim(F.col("Segment"))).isin(
            "premium", "loyal", "standard"
        )
    ) |
    F.col("RegistrationDate").isNull()
)

dq_customer = df_customer_bronze.agg(
    F.count("*").alias("Row_Count"),
    F.countDistinct("CustomerID").alias("UniqueCustomerCount"),
    F.sum(
        F.when(invalid_condition, 1).otherwise(0)
    ).alias("InvalidRowCount")
)

dq_customer = dq_customer.withColumn(
    "DuplicateCustomerCount",
    F.col("Row_Count") - F.col("UniqueCustomerCount")
)

display(dq_customer)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile Silver dönüşümünü yapalım
# Şimdi müşteri isimlerini ve şehirleri temizleyeceğiz. Segment değerlerini standartlaştırıp kayıt tarihinden yeni kolonlar üreteceğiz.
# Kalite kontrolleri
dq_result = dq_customer.first()

assert dq_result["DuplicateCustomerCount"] == 0, \
    "Tekrarlı CustomerID bulundu."

assert dq_result["InvalidRowCount"] == 0, \
    "Geçersiz müşteri kayıtları bulundu."

# Silver dönüşümü
df_customer_silver = (
    df_customer_bronze

    .select(
        F.col("CustomerID")
            .cast("int").alias("CustomerID"),

        F.trim(F.col("CustomerName"))
            .alias("CustomerName"),

        F.trim(F.col("City"))
            .alias("City"),

        F.trim(F.col("Segment"))
            .alias("Segment"),

        F.col("RegistrationDate")
            .cast("date").alias("RegistrationDate")
    )

    # Segment standardizasyonu
    .withColumn(
        "Segment",
        F.when(
            F.lower(F.col("Segment")) == "premium",
            F.lit("Premium")
        )
        .when(
            F.lower(F.col("Segment")) == "loyal",
            F.lit("Loyal")
        )
        .when(
            F.lower(F.col("Segment")) == "standard",
            F.lit("Standard")
        )
    )

    # Yeni tarih alanları
    .withColumn(
        "RegistrationYear",
        F.year("RegistrationDate")
    )

    .withColumn(
        "RegistrationMonthNo",
        F.month("RegistrationDate")
    )

    .withColumn(
        "RegistrationYearMonth",
        F.date_format(
            "RegistrationDate", "yyyy-MM"
        )
    )
)

display(df_customer_silver.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosunu oluşturalım
# MiuulLakeHouse_Silver varsayılan Lakehouse olmalı. Raptiye işaretinin Silver üzerinde olduğunu kontrol et.

# Yazma öncesi son kontrol
assert df_customer_silver.count() == df_customer_bronze.count()

assert df_customer_silver.filter(
    F.col("Segment").isNull()
).count() == 0

# Silver Delta tablosuna yaz
(
    df_customer_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimCustomer")
)

print("slv_DimCustomer başarıyla oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol edelim
df_customer_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_DimCustomer"
)

display(
    df_customer_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("CustomerID").alias("UniqueCustomerCount"),
        F.countDistinct("City").alias("CityCount"),
        F.countDistinct("Segment").alias("SegmentCount")
    )
)

# Segment dağılımını incele
display(
    df_customer_check
    .groupBy("Segment")
    .agg(F.count("*").alias("CustomerCount"))
    .orderBy("Segment")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FactSales ile müşteri eşleşmesini kontrol edelim
df_sales = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

df_missing_customer = df_sales.join(
    df_customer_check.select("CustomerID"),
    on="CustomerID",
    how="left_anti"
)

print(
    "Eşleşmeyen satış kayıt sayısı:",
    df_missing_customer.count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_DimStore to dbo.slv_DimStore**</mark>

# CELL ********************

# Bronze mağaza tablosunu okuyalım
from pyspark.sql import functions as F

df_store_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_DimStore"
)

print("Bronze Row_Count:", df_store_bronze.count())

display(df_store_bronze)
df_store_bronze.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrolü
# Öncelikle mağaza kodlarının benzersizliğini, zorunlu alanları ve açılış tarihlerini kontrol edelim.
invalid_condition = (
    F.col("StoreID").isNull() |
    F.col("StoreName").isNull() |
    (F.length(F.trim("StoreName")) == 0) |
    F.col("Region").isNull() |
    (F.length(F.trim("Region")) == 0) |
    F.col("City").isNull() |
    (F.length(F.trim("City")) == 0) |
    F.to_date("OpeningDate").isNull()
)

dq_store = df_store_bronze.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("StoreID").alias(
        "UniqueStoreCount"
    ),

    F.sum(
        F.when(invalid_condition, 1).otherwise(0)
    ).alias("InvalidRowCount")
)

dq_store = dq_store.withColumn(
    "DuplicateStoreCount",
    F.col("Row_Count") - F.col("UniqueStoreCount")
)

display(dq_store)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile dönüşüm
# Şimdi mağaza, şehir ve bölge isimlerinin başındaki ve sonundaki boşlukları kaldıracağız.
# Ayrıca ardışık boşlukları tek boşluğa indireceğiz.
# Açılış tarihinden yeni analitik kolonlar da oluşturacağız.


# Kalite kontrolü başarısızsa işlemi durdur
dq_result = dq_store.first()

assert dq_result["Row_Count"] == 10
assert dq_result["DuplicateStoreCount"] == 0
assert dq_result["InvalidRowCount"] == 0

# Silver dönüşümü
df_store_silver = (
    df_store_bronze
    .select(
        F.col("StoreID")
            .cast("int").alias("StoreID"),

        F.regexp_replace(
            F.trim(F.col("StoreName")),
            r"\s+", " "
        ).alias("StoreName"),

        F.regexp_replace(
            F.trim(F.col("Region")),
            r"\s+", " "
        ).alias("Region"),

        F.regexp_replace(
            F.trim(F.col("City")),
            r"\s+", " "
        ).alias("City"),

        F.col("OpeningDate")
            .cast("date").alias("OpeningDate")
    )

    # Mağaza konumu
    .withColumn(
        "StoreLocation",
        F.concat_ws(" - ", F.col("City"), F.col("Region"))
    )

    # Açılış yılı
    .withColumn(
        "OpeningYear",
        F.year("OpeningDate")
    )

    # Açılış ayı
    .withColumn(
        "OpeningMonthNo",
        F.month("OpeningDate")
    )

    # Yıl-Ay
    .withColumn(
        "OpeningYearMonth",
        F.date_format("OpeningDate", "yyyy-MM")
    )
)

display(df_store_silver)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosuna yazalım

# Yazma öncesi kayıt kontrolü
assert df_store_silver.count() == 10

# Silver tablosunu oluştur
(
    df_store_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimStore")
)

print("slv_DimStore başarıyla oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları doğrulayalım
df_store_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_DimStore"
)

display(
    df_store_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("StoreID").alias("UniqueStoreCount"),
        F.countDistinct("City").alias("CityCount"),
        F.countDistinct("Region").alias("RegionCount")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Şimdi bölge bazında mağaza dağılımını inceleyelim ;
display(
    df_store_check
    .groupBy("Region")
    .agg(
        F.count("*").alias("StoreCount")
    )
    .orderBy(F.desc("StoreCount"))
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FactSales ile mağaza eşleşmesini kontrol edelim
df_sales = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

df_missing_stores = df_sales.join(
    df_store_check.select("StoreID"),
    on="StoreID",
    how="left_anti"
)

print(
    "Eşleşmeyen satış kayıt sayısı:",
    df_missing_stores.count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_DimDate to dbo.slv_DimDate**</mark>

# CELL ********************

# Bronze tarih tablosunu okuyalım

from pyspark.sql import functions as F

df_date_bronze = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo.bronze_DimDate"
)

print("Bronze Row_Count:", df_date_bronze.count())

display(df_date_bronze.limit(10))
df_date_bronze.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesini kontrol edelim
# Tarih boyutunda üç önemli kontrol yapacağız:
# - DateKey benzersiz mi?
# - Tarih alanlarında NULL var mı?
# - Başlangıç ve bitiş tarihleri arasında eksik gün var mı?

dq_date = df_date_bronze.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("DateKey").alias(
        "UniqueDateKeyCount"
    ),

    F.countDistinct("Date").alias(
        "UniqueDateCount"
    ),

    F.sum(
        F.when(
            F.col("DateKey").isNull() |
            F.col("Date").isNull(),
            1
        ).otherwise(0)
    ).alias("NullRowCount"),

    F.min("Date").alias("MinDate"),
    F.max("Date").alias("MaxDate")
)

dq_date = (
    dq_date
    .withColumn(
        "DuplicateDateKeyCount",
        F.col("Row_Count") - F.col("UniqueDateKeyCount")
    )
    .withColumn(
        "MissingDayCount",
        F.datediff("MaxDate", "MinDate") + 1
        - F.col("UniqueDateCount")
    )
)

display(dq_date)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile Silver tarih dönüşümü
# Şimdi tarih tablomuzu daha zengin hale getireceğiz.

# Özellikle şu alanları ekleyeceğiz:
# Yeni kolon	Açıklama	Örnek
# DayOfWeekNo	Pazartesi = 1, Pazar = 7	1
# DayNameTR	Türkçe gün adı	Pazartesi
# IsWeekend	Hafta sonu kontrolü	0 / 1
# IsMonthStart	Ayın ilk günü mü?	0 / 1
# IsMonthEnd	Ayın son günü mü?	0 / 1
# YearQuarter	Yıl ve çeyrek	2025-Q1

# Veri kalitesi kontrolü
dq_result = dq_date.first()

assert dq_result["Row_Count"] == 651
assert dq_result["DuplicateDateKeyCount"] == 0
assert dq_result["NullRowCount"] == 0
assert dq_result["MissingDayCount"] == 0

# Silver tarih dönüşümü
df_date_silver = (
    df_date_bronze
    .select(
        F.col("DateKey").cast("int").alias("DateKey"),
        F.col("Date").cast("date").alias("Date"),
        F.col("Year").cast("int").alias("Year"),
        F.col("QuarterNo").cast("int").alias("QuarterNo"),
        F.col("MonthNo").cast("int").alias("MonthNo"),
        F.trim("MonthName").alias("MonthName"),
        F.col("DayNo").cast("int").alias("DayNo"),
        F.col("WeekNo").cast("int").alias("WeekNo"),
        F.trim("YearMonth").alias("YearMonth")
    )

    # Haftanın günü: Pazartesi=1, Pazar=7
    .withColumn(
        "DayOfWeekNo",
        ((F.dayofweek("Date") + 5) % 7) + 1
    )

    # Türkçe gün ismi
    .withColumn(
        "DayNameTR",
        F.when(F.col("DayOfWeekNo") == 1, "Pazartesi")
         .when(F.col("DayOfWeekNo") == 2, "Salı")
         .when(F.col("DayOfWeekNo") == 3, "Çarşamba")
         .when(F.col("DayOfWeekNo") == 4, "Perşembe")
         .when(F.col("DayOfWeekNo") == 5, "Cuma")
         .when(F.col("DayOfWeekNo") == 6, "Cumartesi")
         .otherwise("Pazar")
    )

    # Hafta sonu kontrolü
    .withColumn(
        "IsWeekend",
        F.when(F.col("DayOfWeekNo").isin(6, 7), 1)
         .otherwise(0)
    )

    # Ayın ilk günü
    .withColumn(
        "IsMonthStart",
        F.when(F.dayofmonth("Date") == 1, 1)
         .otherwise(0)
    )

    # Ayın son günü
    .withColumn(
        "IsMonthEnd",
        F.when(
            F.col("Date") == F.last_day("Date"), 1
        ).otherwise(0)
    )

    # Yıl ve çeyrek bilgisi
    .withColumn(
        "YearQuarter",
        F.concat(
            F.col("Year").cast("string"),
            F.lit("-Q"),
            F.col("QuarterNo").cast("string")
        )
    )
)

display(df_date_silver.limit(15))



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosuna yazalım

# Yazma öncesi kontrol
assert df_date_silver.count() == 651

# Silver Delta tablosuna yaz
(
    df_date_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimDate")
)

print("slv_DimDate başarıyla oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları doğrulayalım

df_date_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_DimDate"
)

display(
    df_date_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("DateKey").alias("UniqueDateKeyCount"),
        F.min("Date").alias("MinDate"),
        F.max("Date").alias("MaxDate"),
        F.sum("IsWeekend").alias("WeekendDayCount"),
        F.sum("IsMonthStart").alias("MonthStartCount"),
        F.sum("IsMonthEnd").alias("MonthEndCount")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ardından haftanın günlerine göre dağılımı inceleyelim:

display(
    df_date_check
    .groupBy("DayOfWeekNo", "DayNameTR")
    .agg(
        F.count("*").alias("DayCount")
    )
    .orderBy("DayOfWeekNo")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FactSales ile tarih eşleşmesini kontrol edelim
# Son olarak satış tarihlerimizin yeni tarih boyutunda karşılığı var mı, bakalım.

df_sales = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo.slv_FactSales"
)

df_missing_dates = df_sales.join(
    df_date_check.select("Date"),
    df_sales["SaleDate"] == df_date_check["Date"],
    "left_anti"
)

print(
    "Tarih boyutunda bulunmayan satışlar:",
    df_missing_dates.count()
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### Silver katmanı genel doğrulama**</mark>

# CELL ********************

# Aşağıdaki kod her tablo için Bronze/Silver kayıt sayılarını, Primary Key tekrarlarını ve NULL anahtarları kontrol eder.

from pyspark.sql import functions as F

workspace = "`Miuul_Student_2`"

# Tablo konfigürasyonu
tables = [
    ("FactSales", "SalesID", 1200),
    ("FactReturns", "ReturnID", 70),
    ("DimProduct", "ProductID", 25),
    ("DimCustomer", "CustomerID", 100),
    ("DimStore", "StoreID", 10),
    ("DimDate", "DateKey", 651)
]

results = []

for table_name, primary_key, expected_count in tables:

    bronze_table = (
        f"{workspace}.MiuulLakeHouse_Bronze."
        f"dbo.bronze_{table_name}"
    )

    silver_table = (
        f"{workspace}.MiuulLakeHouse_Silver."
        f"dbo.slv_{table_name}"
    )

    bronze_exists = spark.catalog.tableExists(bronze_table)
    silver_exists = spark.catalog.tableExists(silver_table)

    bronze_count = (
        spark.table(bronze_table).count()
        if bronze_exists else -1
    )

    silver_count = -1
    duplicate_count = -1
    null_key_count = -1

    if silver_exists:
        df = spark.table(silver_table)

        silver_count = df.count()

        duplicate_count = (
            silver_count
            - df.select(primary_key).distinct().count()
        )

        null_key_count = df.filter(
            F.col(primary_key).isNull()
        ).count()

    if not bronze_exists or not silver_exists:
        status = "MISSING"
    elif (
        bronze_count == expected_count
        and silver_count == expected_count
        and duplicate_count == 0
        and null_key_count == 0
    ):
        status = "PASS"
    else:
        status = "FAIL"

    results.append((
        table_name,
        expected_count,
        bronze_count,
        silver_count,
        duplicate_count,
        null_key_count,
        status
    ))

# Sonuçları tek tabloda göster
df_validation = spark.createDataFrame(
    results,
    [
        "TableName",
        "Expected_Row_Count",
        "Bronze_Row_Count",
        "Silver_Row_Count",
        "Duplicate_Key_Count",
        "Null_Key_Count",
        "Status"
    ]
)

display(df_validation)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fact ve Dimension referans bütünlüğü
# Bütün tablolar PASS durumundaysa ikinci aşamaya geçelim.

# Bu kontrol sayesinde şu soruları cevaplayacağız:
# - Satışlarda tanımsız ürün var mı?
# - Tanımsız müşteri veya mağaza var mı?
# - Satış tarihleri tarih boyutunda mevcut mu?
# - İade kayıtlarının karşılık geldiği satışlar var mı?
# - İade tarihleri takvimde bulunuyor mu?


# Önce tüm tabloların hazır olduğundan emin ol
assert all(r[-1] == "PASS" for r in results), (
    "Silver tablolarında eksik veya hatalı sonuç var."
)

base = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."

sales = spark.table(base + "slv_FactSales")
returns = spark.table(base + "slv_FactReturns")
products = spark.table(base + "slv_DimProduct")
customers = spark.table(base + "slv_DimCustomer")
stores = spark.table(base + "slv_DimStore")
dates = spark.table(base + "slv_DimDate")

checks = [
    (
        "Sales - Product",
        sales.select("ProductID"),
        products.select("ProductID"),
        "ProductID"
    ),
    (
        "Sales - Customer",
        sales.select("CustomerID"),
        customers.select("CustomerID"),
        "CustomerID"
    ),
    (
        "Sales - Store",
        sales.select("StoreID"),
        stores.select("StoreID"),
        "StoreID"
    ),
    (
        "Sales - Date",
        sales.select(F.col("SaleDate").alias("Date")),
        dates.select("Date"),
        "Date"
    ),
    (
        "Returns - Sales",
        returns.select("SalesID"),
        sales.select("SalesID"),
        "SalesID"
    ),
    (
        "Returns - Date",
        returns.select(F.col("ReturnDate").alias("Date")),
        dates.select("Date"),
        "Date"
    )
]

ri_results = []

for check_name, fact_df, dim_df, key in checks:

    missing_count = (
        fact_df
        .join(dim_df, on=key, how="left_anti")
        .count()
    )

    ri_results.append(
        (check_name, missing_count)
    )

display(
    spark.createDataFrame(
        ri_results,
        ["Relationship", "Missing_References"]
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Finansal tutar mutabakatı
# Şimdi satış ve iade tutarlarının Bronze'dan Silver'a geçerken değişmediğini doğrulayalım.

bronze_base = "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo."

bronze_sales = spark.table(
    bronze_base + "bronze_FactSales"
)

bronze_returns = spark.table(
    bronze_base + "bronze_FactReturns"
)

amount_checks = [
    (
        "SalesAmount",
        bronze_sales.agg(F.sum("SalesAmount")).first()[0],
        sales.agg(F.sum("SalesAmount")).first()[0]
    ),
    (
        "ReturnAmount",
        bronze_returns.agg(F.sum("ReturnAmount")).first()[0],
        returns.agg(F.sum("ReturnAmount")).first()[0]
    )
]

amount_results = []

for amount_name, bronze_amount, silver_amount in amount_checks:

    difference = silver_amount - bronze_amount

    amount_results.append((
        amount_name,
        float(bronze_amount),
        float(silver_amount),
        float(difference),
        "PASS" if abs(difference) <= 0.01 else "FAIL"
    ))

display(
    spark.createDataFrame(
        amount_results,
        [
            "Metric",
            "BronzeAmount",
            "SilverAmount",
            "Difference",
            "Status"
        ]
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### Excel&CSV to Silver**</mark>

# CELL ********************

# Bronze tabloları okuma işlemi

from pyspark.sql import functions as F

bronze = "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo."

df_channel = spark.table(
    bronze + "bronze_DimSalesChannel"
)

df_payment = spark.table(
    bronze + "bronze_DimPaymentMethod"
)

print("Satış kanalı sayısı:", df_channel.count())
print("Ödeme yöntemi sayısı:", df_payment.count())

display(df_channel)
display(df_payment)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Temizlik ve Dönüşüm işlemleri

from pyspark.sql import functions as F

def prepare_dimension(df, key_col, text_cols, flag_col):

    # Veri tipleri ve metin temizliği
    df_clean = df.select(
        F.col(key_col).cast("int").alias(key_col),

        *[
            F.trim(F.col(c).cast("string")).alias(c)
            for c in text_cols
        ],

        F.col(flag_col).cast("int").alias(flag_col)
    )

    # Zorunlu alan kontrolü
    invalid_condition = (
        F.col(key_col).isNull() |
        F.col(flag_col).isNull() |
        (~F.col(flag_col).isin(0, 1))
    )

    for c in text_cols:
        invalid_condition = (
            invalid_condition |
            F.col(c).isNull() |
            (F.length(F.col(c)) == 0)
        )

    assert df_clean.filter(invalid_condition).count() == 0, (
        "Geçersiz veya boş alan bulundu."
    )

    # Primary Key benzersizlik kontrolü
    assert df_clean.count() == (
        df_clean.select(key_col).distinct().count()
    ), "Tekrarlı dimension anahtarı bulundu."

    return df_clean


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sales Channel Tablo Kontrol Check

df_channel_silver = prepare_dimension(
    df=df_channel,
    key_col="SalesChannelID",
    text_cols=[
        "ChannelCode",
        "ChannelName",
        "ChannelGroup"
    ],
    flag_col="IsDigital"
)

assert df_channel_silver.count() == 4

display(df_channel_silver)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Payment Method Tablo Kontrol Check
df_payment_silver = prepare_dimension(
    df=df_payment,
    key_col="PaymentMethodID",
    text_cols=[
        "PaymentCode",
        "PaymentMethodName",
        "PaymentGroup"
    ],
    flag_col="IsElectronic"
)

assert df_payment_silver.count() == 5

display(df_payment_silver)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta Yazma İşlemi

channel_ids = {
    r["SalesChannelID"]
    for r in df_channel_silver.select("SalesChannelID").collect()
}

payment_ids = {
    r["PaymentMethodID"]
    for r in df_payment_silver.select("PaymentMethodID").collect()
}

assert channel_ids == {1, 2, 3, 4}
assert payment_ids == {1, 2, 3, 4, 5}

# Silver varsayılan Lakehouse olmalı

(
    df_channel_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimSalesChannel")
)

(
    df_payment_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_DimPaymentMethod")
)

print("İki yeni Silver Dimension oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuç kontrolü
silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."

df_channel_check = spark.table(
    silver + "slv_DimSalesChannel"
)

df_payment_check = spark.table(
    silver + "slv_DimPaymentMethod"
)

print("SalesChannel:", df_channel_check.count())
print("PaymentMethod:", df_payment_check.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
