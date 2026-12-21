# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "a65af1bd-00c7-482c-bb9e-940c8d35bf9f",
# META       "default_lakehouse_name": "MiuulLakeHouse_Gold",
# META       "default_lakehouse_workspace_id": "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5",
# META       "known_lakehouses": [
# META         {
# META           "id": "a65af1bd-00c7-482c-bb9e-940c8d35bf9f"
# META         },
# META         {
# META           "id": "e569f3e1-cb9e-47e3-8268-6c2c71bc8fd1"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## <mark># <mark># **##### dbo.slv_FactSales to dbo.gld_FactSales**</mark></mark>

# CELL ********************

# Silver tablolarını okuyalım

from pyspark.sql import functions as F

silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."

df_sales = spark.table(
    silver + "slv_FactSales"
)

df_product = spark.table(
    silver + "slv_DimProduct"
)

print("Satış sayısı:", df_sales.count())
print("Ürün sayısı:", df_product.count())

display(df_sales.limit(5))
display(df_product.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# JOIN ve iş kurallarını uygulama
# join() ile iki DataFrame'i birleştirme
# left_anti ile eşleşmeyen kayıtları tespit etme
# withColumn() ile iş kurallarından yeni hesaplanan alanlar oluşturma
# Fact tablosunun satır seviyesini (grain) koruma
# ProductID kontrolü

assert df_product.count() == (
    df_product.select("ProductID").distinct().count()
), "Ürün dimension tablosunda tekrar var."

# Eşleşmeyen satış kontrolü
missing = df_sales.join(
    df_product.select("ProductID"),
    on="ProductID",
    how="left_anti"
).count()

assert missing == 0, "Eşleşmeyen ürün bulundu."

# Maliyet kontrolü
invalid_costs = df_product.filter(
    F.col("UnitCost").isNull() |
    (F.col("UnitCost") < 0)
).count()

assert invalid_costs == 0, "Geçersiz ürün maliyeti bulundu."

# Satışa ürün maliyetini ekle
df_gold_sales = (
    df_sales
    .join(
        df_product.select("ProductID", "UnitCost"),
        on="ProductID",
        how="left"
    )
    .withColumn(
        "CostAmount",
        (
            F.col("Quantity") * F.col("UnitCost")
        ).cast("decimal(18,2)")
    )
    .withColumn(
        "GrossProfitBeforeReturns",
        (
            F.col("SalesAmount") - F.col("CostAmount")
        ).cast("decimal(18,2)")
    )
)

display(
    df_gold_sales.select(
        "SalesID",
        "ProductID",
        "Quantity",
        "SalesAmount",
        "UnitCost",
        "CostAmount",
        "GrossProfitBeforeReturns"
    ).limit(10)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold FactSales tablosuna yazma
# Önce JOIN sonrasında kayıt ve satış tutarlarının değişmediğini kontrol ediyoruz

# Kayıt ve toplam tutar mutabakatı
assert df_gold_sales.count() == df_sales.count(), (
    "JOIN sonrası kayıt sayısı değişti."
)

silver_amount = df_sales.agg(
    F.sum("SalesAmount")
).first()[0]

gold_amount = df_gold_sales.agg(
    F.sum("SalesAmount")
).first()[0]

assert silver_amount == gold_amount, (
    "Silver ve Gold satış toplamları farklı."
)

# Gold varsayılan Lakehouse olmalı
(
    df_gold_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactSales")
)

print("Gold FactSales başarıyla oluşturuldu.")

# Bu işlem yalnızca hedef dbo.gld_FactSales tablosunu oluşturur veya mevcutsa yeniden yazar


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol et
df_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo.gld_FactSales"
)

display(
    df_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("SalesID").alias("UniqueSalesCount"),
        F.sum("SalesAmount").alias("TotalSalesAmount"),
        F.sum("CostAmount").alias("TotalCostAmount"),
        F.sum("GrossProfitBeforeReturns").alias("TotalGrossProfit")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark># <mark># **##### dbo.slv_FactReturns to dbo.gld_FactReturns**</mark></mark>

# CELL ********************

# Kaynakları okuyup birleştirme

from pyspark.sql import functions as F

silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."
gold = "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo."

df_returns = spark.table(
    silver + "slv_FactReturns"
)

df_sales = spark.table(
    gold + "gld_FactSales"
)

# Satışlardan iade hesabı için gerekli bilgileri al
df_sales_ref = df_sales.select(
    "SalesID",
    F.col("ProductID").alias("OriginalProductID"),
    F.col("Quantity").alias("SoldQuantity"),
    F.col("UnitCost").alias("OriginalUnitCost"),
    F.col("SalesAmount").alias("OriginalSalesAmount")
)

# İadeleri satışlarla eşleştir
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

# Gold iş kurallarını uygula
# Hesaplama	Formül
# İade tutarı	Kaynaktaki ReturnAmount
# İade maliyeti	ReturnQuantity × ReturnUnitCost
# Kâr üzerindeki iade etkisi	ReturnAmount − ReturnCostAmount

# Önemli: ReturnAmount zaten kaynakta toplam iade tutarı olarak bulunduğundan tekrar ReturnQuantity ile çarpmıyoruz.

# Veri kalitesi kontrolleri
assert df_returns.count() == df_joined.count()

assert (
    df_returns.count()
    == df_returns.select("ReturnID").distinct().count()
), "Tekrarlı ReturnID bulundu."

invalid_count = df_joined.filter(
    F.col("OriginalProductID").isNull() |
    F.col("OriginalUnitCost").isNull() |
    (F.col("ProductID") != F.col("OriginalProductID")) |
    F.col("ReturnQuantity").isNull() |
    (F.col("ReturnQuantity") <= 0) |
    (F.col("ReturnQuantity") > F.col("SoldQuantity")) |
    F.col("ReturnAmount").isNull() |
    (F.col("ReturnAmount") < 0) |
    (F.col("ReturnAmount") > F.col("OriginalSalesAmount"))
).count()

assert invalid_count == 0, (
    f"Geçersiz iade kaydı bulundu: {invalid_count}"
)

# Gold dönüşümü
df_gold_returns = (
    df_joined

    .withColumn(
        "ReturnUnitCost",
        F.col("OriginalUnitCost").cast("decimal(18,2)")
    )

    # İade edilen ürünlerin maliyet etkisi
    .withColumn(
        "ReturnCostAmount",
        (
            F.col("ReturnQuantity")
            * F.col("ReturnUnitCost")
        ).cast("decimal(18,2)")
    )

    # İadenin brüt kârdan düşülecek etkisi
    .withColumn(
        "ReturnProfitImpact",
        (
            F.col("ReturnAmount")
            - F.col("ReturnCostAmount")
        ).cast("decimal(18,2)")
    )

    .select(
        "ReturnID",
        "SalesID",
        "OrderID",
        "ReturnDate",
        "OriginalSaleDate",
        "ProductID",
        "CustomerID",
        "StoreID",
        "ReturnQuantity",
        "ReturnAmount",
        "DaysToReturn",
        "ReturnYear",
        "ReturnMonthNo",
        "ReturnYearMonth",
        "ReturnUnitCost",
        "ReturnCostAmount",
        "ReturnProfitImpact"
    )
)

display(df_gold_returns.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold Delta tablosuna yazalım

# Kayıt ve tutar mutabakatı
assert df_gold_returns.count() == df_returns.count()

assert (
    df_gold_returns.agg(F.sum("ReturnAmount")).first()[0]
    == df_returns.agg(F.sum("ReturnAmount")).first()[0]
)

# Gold varsayılan Lakehouse olmalı
(
    df_gold_returns.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactReturns")
)

print("gld_FactReturns başarıyla oluşturuldu.")

# Bu işlem yalnızca Gold'daki gld_FactReturns tablosunu oluşturur veya yeniden yazar.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları doğrula

df_check = spark.table(
    "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo.gld_FactReturns"
)

display(
    df_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("ReturnID").alias("UniqueReturnCount"),
        F.sum("ReturnAmount").alias("TotalReturnAmount"),
        F.sum("ReturnCostAmount").alias("TotalReturnCost"),
        F.sum("ReturnProfitImpact").alias("TotalReturnProfitImpact")
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# MARKDOWN ********************

# ## <mark># <mark># **##### dbo.slv_DIM to dbo.gld_DIM**</mark></mark>

# CELL ********************


from pyspark.sql import functions as F

silver_base = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."

# Dimension konfigürasyonu
dimensions = [
    {
        "name": "DimProduct",
        "key": "ProductID",
        "expected": 25,
        "columns": [
            "ProductID", "ProductName",
            "CategoryName", "BrandName",
            "BrandNameNormalized", "UnitCost"
        ]
    },
    {
        "name": "DimCustomer",
        "key": "CustomerID",
        "expected": 100,
        "columns": [
            "CustomerID", "CustomerName",
            "City", "Segment", "RegistrationDate",
            "RegistrationYear", "RegistrationMonthNo",
            "RegistrationYearMonth"
        ]
    },
    {
        "name": "DimStore",
        "key": "StoreID",
        "expected": 10,
        "columns": [
            "StoreID", "StoreName", "City",
            "Region", "OpeningDate",
            "StoreLocation", "OpeningYear",
            "OpeningMonthNo", "OpeningYearMonth"
        ]
    },
    {
        "name": "DimDate",
        "key": "DateKey",
        "expected": 651,
        "columns": [
            "DateKey", "Date", "Year",
            "QuarterNo", "MonthNo", "MonthName",
            "DayNo", "WeekNo", "YearMonth",
            "DayOfWeekNo", "DayNameTR",
            "IsWeekend", "IsMonthStart",
            "IsMonthEnd", "YearQuarter"
        ]
    }
]

# Önce tüm kaynakları kontrol et
prepared = []

for cfg in dimensions:

    source = silver_base + "slv_" + cfg["name"]
    df = spark.table(source).select(*cfg["columns"])

    row_count = df.count()
    unique_count = df.select(cfg["key"]).distinct().count()
    null_count = df.filter(
        F.col(cfg["key"]).isNull()
    ).count()

    assert row_count == cfg["expected"], (
        f"{cfg['name']}: Beklenmeyen kayıt sayısı."
    )

    assert row_count == unique_count, (
        f"{cfg['name']}: Tekrarlı anahtar bulundu."
    )

    assert null_count == 0, (
        f"{cfg['name']}: NULL anahtar bulundu."
    )

    prepared.append((cfg, df))

print("Tüm Dimension kaynak kontrolleri başarılı.")

# Gold tablolarını oluştur
for cfg, df in prepared:

    target = "dbo.gld_" + cfg["name"]

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    print(f"{target} oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


gold_base = "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo."

validation = []

for cfg in dimensions:

    table_name = "gld_" + cfg["name"]

    df = spark.table(gold_base + table_name)

    validation.append((
        table_name,
        df.count(),
        df.select(cfg["key"]).distinct().count(),
        cfg["expected"]
    ))

df_validation = spark.createDataFrame(
    validation,
    [
        "TableName",
        "Row_Count",
        "UniqueKeyCount",
        "ExpectedCount"
    ]
)

display(df_validation)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### Excel&CSV to Gold**</mark>

# CELL ********************

#Silver dan verilerin okunması ve Gold tarafta ilgili tabloların oluşturulması.

from pyspark.sql import functions as F

silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."
gold = "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo."

dimensions = [
    ("DimSalesChannel", "SalesChannelID", 4),
    ("DimPaymentMethod", "PaymentMethodID", 5)
]

prepared = []

# Önce iki Silver kaynağını doğrula
for name, key, expected in dimensions:
    df = spark.table(silver + "slv_" + name)

    assert df.count() == expected, f"{name}: Kayıt sayısı hatalı"
    assert df.filter(F.col(key).isNull()).count() == 0
    assert df.select(key).distinct().count() == expected

    prepared.append((name, df))

# Gold tablolarını oluştur
for name, df in prepared:
    target = "dbo.gld_" + name

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )

    print(target, "oluşturuldu.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold Fact Sales Tablosuna Yeni gelen 2 Boyut tablosuna ait primary key lerin eklenmesi.

df_sales = spark.table(
    silver + "slv_FactSales"
)

df_products = spark.table(
    silver + "slv_DimProduct"
).select("ProductID", "UnitCost")

# JOIN öncesi anahtar kontrolleri
assert df_products.count() == (
    df_products.select("ProductID").distinct().count()
)

assert df_sales.join(
    df_products, "ProductID", "left_anti"
).count() == 0

# Gold FactSales dönüşümü
df_gold_sales = (
    df_sales
    .join(df_products, "ProductID", "left")

    .withColumn(
        "CostAmount",
        (F.col("Quantity") * F.col("UnitCost"))
        .cast("decimal(18,2)")
    )

    .withColumn(
        "GrossProfitBeforeReturns",
        (F.col("SalesAmount") - F.col("CostAmount"))
        .cast("decimal(18,2)")
    )

    # Sipariş bazlı sentetik satış kanalı
    .withColumn(
        "SalesChannelID",
        (
            F.pmod(F.col("OrderID") - 10001, 4) + 1
        ).cast("int")
    )

    # Sipariş bazlı sentetik ödeme yöntemi
    .withColumn(
        "PaymentMethodID",
        (
            F.pmod(F.col("OrderID") - 10001, 5) + 1
        ).cast("int")
    )
)

assert df_gold_sales.count() == 1200

assert df_gold_sales.agg(
    F.sum("SalesAmount")
).first()[0] == df_sales.agg(
    F.sum("SalesAmount")
).first()[0]

# Gold FactSales'i yeni şemayla oluştur
(
    df_gold_sales.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactSales")
)

print("Gold FactSales güncellendi.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold Fact Returns Tablosuna Yeni gelen 2 Boyut tablosuna ait primary key lerin eklenmesi.

df_returns = spark.table(
    silver + "slv_FactReturns"
)

df_sales_gold = spark.table(
    gold + "gld_FactSales"
)

df_sales_ref = df_sales_gold.select(
    "SalesID",
    F.col("ProductID").alias("OriginalProductID"),
    F.col("Quantity").alias("SoldQuantity"),
    F.col("UnitCost").alias("OriginalUnitCost"),
    "SalesChannelID",
    "PaymentMethodID"
)

df_joined = df_returns.join(
    df_sales_ref, "SalesID", "left"
)

# İadeler doğru satışa eşleşiyor mu?
invalid = df_joined.filter(
    F.col("OriginalProductID").isNull() |
    (F.col("ProductID") != F.col("OriginalProductID")) |
    F.col("OriginalUnitCost").isNull() |
    (F.col("ReturnQuantity") <= 0) |
    (F.col("ReturnQuantity") > F.col("SoldQuantity")) |
    F.col("SalesChannelID").isNull() |
    F.col("PaymentMethodID").isNull()
).count()

assert invalid == 0

df_gold_returns = (
    df_joined

    .withColumn(
        "ReturnUnitCost",
        F.col("OriginalUnitCost").cast("decimal(18,2)")
    )

    .withColumn(
        "ReturnCostAmount",
        (
            F.col("ReturnQuantity") * F.col("ReturnUnitCost")
        ).cast("decimal(18,2)")
    )

    .withColumn(
        "ReturnProfitImpact",
        (
            F.col("ReturnAmount") - F.col("ReturnCostAmount")
        ).cast("decimal(18,2)")
    )

    .drop(
        "OriginalProductID",
        "SoldQuantity",
        "OriginalUnitCost"
    )
)

assert df_gold_returns.count() == 70

# İade tutarlarının korunduğunu doğrula
assert df_gold_returns.agg(
    F.sum("ReturnAmount")
).first()[0] == df_returns.agg(
    F.sum("ReturnAmount")
).first()[0]

(
    df_gold_returns.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactReturns")
)

print("Gold FactReturns güncellendi.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


tables = [
    "gld_FactSales",
    "gld_FactReturns",
    "gld_DimProduct",
    "gld_DimCustomer",
    "gld_DimStore",
    "gld_DimDate",
    "gld_DimSalesChannel",
    "gld_DimPaymentMethod"
]

results = []

for table in tables:
    df = spark.table(gold + table)

    results.append(
        (table, df.count())
    )

display(
    spark.createDataFrame(
        results, ["TableName", "Row_Count"]
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


sales = spark.table(gold + "gld_FactSales")
channels = spark.table(gold + "gld_DimSalesChannel")
payments = spark.table(gold + "gld_DimPaymentMethod")

# Kanal bazında satış performansı
display(
    sales.join(channels, "SalesChannelID", "left")
    .groupBy("ChannelName")
    .agg(
        F.count("*").alias("SalesRow_Count"),
        F.sum("SalesAmount").alias("TotalSales")
    )
    .orderBy(F.desc("TotalSales"))
)

# Ödeme yöntemi bazında satış performansı
display(
    sales.join(payments, "PaymentMethodID", "left")
    .groupBy("PaymentMethodName")
    .agg(
        F.count("*").alias("SalesRow_Count"),
        F.sum("SalesAmount").alias("TotalSales")
    )
    .orderBy(F.desc("TotalSales"))
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
