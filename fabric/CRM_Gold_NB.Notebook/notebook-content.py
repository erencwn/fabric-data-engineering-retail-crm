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

# ## <mark>**##### Silver CRM tablolarını okuma**</mark>

# CELL ********************

# Silver CRM tablolarını okuyalım

from pyspark.sql import functions as F

silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."
gold = "`Miuul_Student_2`.MiuulLakeHouse_Gold.dbo."

df_lead = spark.table(
    silver + "slv_CRM_Lead"
)

df_opp = spark.table(
    silver + "slv_CRM_Opportunity"
)

df_activity = spark.table(
    silver + "slv_CRM_Activity"
)

print("Lead sayısı:", df_lead.count())
print("Fırsat sayısı:", df_opp.count())
print("Aktivite sayısı:", df_activity.count())

# gld_FactSales ve gld_FactReturns'e bu notebook'ta hiçbir şey yazmıyoruz, sadece okuyoruz.
# En sonda değişmediklerini kontrol etmek için şimdiki kayıt sayılarını alalım.
sales_count_before = spark.table(gold + "gld_FactSales").count()
returns_count_before = spark.table(gold + "gld_FactReturns").count()

print("gld_FactSales:", sales_count_before)
print("gld_FactReturns:", returns_count_before)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.slv_CRM_Lead to dbo.gld_FactCRMLead**</mark>

# CELL ********************

# Gold Lead tablosu
# Dönüşüm oranını raporda kolay hesaplamak için IsConverted kolonu ekliyoruz.

df_gold_lead = (
    df_lead
    .withColumn(
        "IsConverted",
        F.when(F.col("LeadStatus") == "Converted", 1)
         .otherwise(0)
    )
)

assert df_gold_lead.count() == df_lead.count(), (
    "Lead: Silver ve Gold kayıt sayıları farklı."
)

# Gold varsayılan Lakehouse olmalı
(
    df_gold_lead.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactCRMLead")
)

print("gld_FactCRMLead başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.slv_CRM_Opportunity to dbo.gld_FactCRMOpportunity**</mark>

# CELL ********************

# Satışları önce OrderID seviyesinde toplayalım
# gld_FactSales'te bir sipariş birden fazla satırda olabiliyor (her ürün ayrı satır).
# Fırsatlarla direkt join yaparsak fırsat satırları çoğalır ve tutarlar katlanır.
# Bu yüzden önce sipariş bazında topluyoruz, sonra birleştiriyoruz.

df_sales = spark.table(
    gold + "gld_FactSales"
)

# CRM tarafında OrderID BIGINT, satışta INT. Join'den önce tipleri eşitliyoruz.
df_order_sales = (
    df_sales
    .groupBy(F.col("OrderID").cast("bigint").alias("OrderID"))
    .agg(
        F.sum("SalesAmount").alias("OrderSalesAmount"),
        F.sum("Quantity").alias("OrderQuantity"),
        F.count("*").alias("OrderLineCount")
    )
)

# Toplama sonrası her OrderID tek satır olmalı
assert df_order_sales.count() == (
    df_order_sales.select("OrderID").distinct().count()
), "Sipariş toplamında tekrarlı OrderID var."

# Net tutarı da görebilmek için iadeleri aynı şekilde sipariş bazında toplayalım
df_order_returns = (
    spark.table(gold + "gld_FactReturns")
    .groupBy(F.col("OrderID").cast("bigint").alias("OrderID"))
    .agg(
        F.sum("ReturnAmount").alias("OrderReturnAmount")
    )
)

print("gld_FactSales satır sayısı:", df_sales.count())
print("Sipariş sayısı:", df_order_sales.count())

display(df_order_sales.orderBy(F.desc("OrderLineCount")).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fırsatları sipariş toplamlarıyla birleştirelim
# RealizedSalesAmount sadece kazanılmış (Won) ve siparişi gld_FactSales'te bulunan fırsatlarda dolu, diğerlerinde 0.

is_won = F.col("OpportunityStatus") == "Won"

df_gold_opp = (
    df_opp
    .join(df_order_sales, on="OrderID", how="left")
    .join(df_order_returns, on="OrderID", how="left")

    .withColumn("IsWon", F.when(is_won, 1).otherwise(0))
    .withColumn("IsLost", F.when(F.col("OpportunityStatus") == "Lost", 1).otherwise(0))
    .withColumn("IsOpen", F.when(F.col("OpportunityStatus") == "Open", 1).otherwise(0))

    # Kazanılmış ve siparişi bulunan fırsat
    .withColumn(
        "IsOrderMatched",
        F.when(
            is_won & F.col("OrderSalesAmount").isNotNull(), 1
        ).otherwise(0)
    )

    # Gerçekleşen satış tutarı
    .withColumn(
        "RealizedSalesAmount",
        F.when(
            F.col("IsOrderMatched") == 1, F.col("OrderSalesAmount")
        ).otherwise(F.lit(0))
        .cast("decimal(18,2)")
    )

    # Aynı siparişe ait iade tutarı
    .withColumn(
        "RealizedReturnAmount",
        F.when(
            F.col("IsOrderMatched") == 1,
            F.coalesce(F.col("OrderReturnAmount"), F.lit(0))
        ).otherwise(F.lit(0))
        .cast("decimal(18,2)")
    )

    # İadeler düşüldükten sonra kalan tutar
    .withColumn(
        "NetRealizedAmount",
        (
            F.col("RealizedSalesAmount") - F.col("RealizedReturnAmount")
        ).cast("decimal(18,2)")
    )

    .withColumn(
        "RealizedQuantity",
        F.when(F.col("IsOrderMatched") == 1, F.col("OrderQuantity"))
         .otherwise(F.lit(0))
    )

    .withColumn(
        "OrderLineCount",
        F.when(F.col("IsOrderMatched") == 1, F.col("OrderLineCount"))
         .otherwise(F.lit(0))
    )

    .select(
        "OpportunityID",
        "LeadID",
        "CustomerID",
        "CreatedDate",
        "ClosedDate",
        "OpportunityStatus",
        "IsWon",
        "IsLost",
        "IsOpen",
        "ExpectedAmount",
        "OrderID",
        "IsOrderMatched",
        "RealizedSalesAmount",
        "RealizedReturnAmount",
        "NetRealizedAmount",
        "RealizedQuantity",
        "OrderLineCount",
        "DaysToClose",
        "CreatedYear",
        "CreatedMonthNo",
        "CreatedYearMonth"
    )
)

display(
    df_gold_opp
    .filter(F.col("IsWon") == 1)
    .select(
        "OpportunityID",
        "OrderID",
        "ExpectedAmount",
        "RealizedSalesAmount",
        "RealizedReturnAmount",
        "NetRealizedAmount",
        "OrderLineCount"
    )
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gold'a yazmadan önce kontrol edelim

# 1. Join sonrası fırsat sayısı değişmemeli
assert df_gold_opp.count() == df_opp.count(), (
    "JOIN sonrası kayıt sayısı değişti."
)

# 2. Beklenen tutar toplamı değişmemeli
assert (
    df_gold_opp.agg(F.sum("ExpectedAmount")).first()[0]
    == df_opp.agg(F.sum("ExpectedAmount")).first()[0]
), "ExpectedAmount toplamı değişti."

# 3. Önce toplamasaydık ne olurdu, farkı görelim
naive_count = (
    df_opp
    .join(
        df_sales.select(F.col("OrderID").cast("bigint").alias("OrderID")),
        on="OrderID",
        how="left"
    )
    .count()
)

print("Fırsat sayısı:", df_opp.count())
print("Önce toplayıp join:", df_gold_opp.count())
print("Direkt join yapılsaydı:", naive_count, "(", naive_count - df_opp.count(), "fazla satır )")

# Gold varsayılan Lakehouse olmalı
(
    df_gold_opp.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactCRMOpportunity")
)

print("gld_FactCRMOpportunity başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol edelim
df_opp_check = spark.table(
    gold + "gld_FactCRMOpportunity"
)

display(
    df_opp_check.agg(
        F.count("*").alias("Row_Count"),
        F.sum("IsWon").alias("WonCount"),
        F.sum("IsOrderMatched").alias("MatchedOrderCount"),
        F.sum("ExpectedAmount").alias("TotalExpectedAmount"),
        F.sum("RealizedSalesAmount").alias("TotalRealizedSalesAmount"),
        F.sum("NetRealizedAmount").alias("TotalNetRealizedAmount")
    )
)

# Siparişi gld_FactSales'te bulunamayan kazanılmış fırsat var mı?
df_unmatched = df_opp_check.filter(
    (F.col("IsWon") == 1) & (F.col("IsOrderMatched") == 0)
)

print("Siparişi bulunamayan kazanılmış fırsat:", df_unmatched.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# İş kuralı kontrolü: satışlar doğru toplandı mı?
# Kaynak script'te ExpectedAmount, siparişin satış toplamının 1,10 katı olarak üretilmiş.
# Satışları OrderID bazında doğru topladıysak her eşleşen fırsatta RealizedSalesAmount x 1,10 = ExpectedAmount olmalı.
# Direkt join yapsaydık çok satırlı siparişlerde tutar katlanır ve bu eşitlik bozulurdu.

# Not: Bu eşitlik ödevin örnek verisine özel. Gerçek CRM verisinde beklenen ve gerçekleşen tutar farklı olur,
# o yüzden pipeline'ı durdurmuyoruz, sadece PASS / FAIL gösteriyoruz.

df_amount_check = (
    df_opp_check
    .filter(F.col("IsOrderMatched") == 1)
    .withColumn(
        "ExpectedFromSales",
        (
            F.col("RealizedSalesAmount") * F.lit(1.10).cast("decimal(3,2)")
        ).cast("decimal(18,2)")
    )
    .withColumn(
        "Difference",
        F.abs(F.col("ExpectedAmount") - F.col("ExpectedFromSales"))
    )
)

mismatch_count = df_amount_check.filter(F.col("Difference") > 0.01).count()

display(
    df_amount_check.agg(
        F.count("*").alias("MatchedOpportunityCount"),
        F.sum("ExpectedAmount").alias("TotalExpectedAmount"),
        F.sum("RealizedSalesAmount").alias("TotalRealizedSalesAmount"),
        F.round(
            F.sum("ExpectedAmount") / F.sum("RealizedSalesAmount"), 4
        ).alias("Expected_Realized_Ratio"),
        F.max("Difference").alias("MaxDifference")
    )
    .withColumn(
        "Status",
        F.lit("PASS" if mismatch_count == 0 else "FAIL")
    )
)

print("Tutarı uyuşmayan fırsat:", mismatch_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.slv_CRM_Activity to dbo.gld_FactCRMActivity**</mark>

# CELL ********************

# Gold Activity tablosu

df_gold_activity = (
    df_activity
    .withColumn(
        "IsCompleted",
        F.when(F.col("ActivityResult") == "Completed", 1)
         .otherwise(0)
    )
)

assert df_gold_activity.count() == df_activity.count(), (
    "Activity: Silver ve Gold kayıt sayıları farklı."
)

# Gold varsayılan Lakehouse olmalı
(
    df_gold_activity.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.gld_FactCRMActivity")
)

print("gld_FactCRMActivity başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### CRM Gold genel doğrulama**</mark>

# CELL ********************

# Silver / Gold kayıt sayıları ve satış / iade tablolarının değişmediği kontrolü

tables = [
    ("slv_CRM_Lead", "gld_FactCRMLead"),
    ("slv_CRM_Opportunity", "gld_FactCRMOpportunity"),
    ("slv_CRM_Activity", "gld_FactCRMActivity")
]

results = []

for silver_table, gold_table in tables:

    silver_count = spark.table(silver + silver_table).count()
    gold_count = spark.table(gold + gold_table).count()

    results.append((
        gold_table,
        silver_count,
        gold_count,
        "PASS" if silver_count == gold_count else "FAIL"
    ))

sales_count_after = spark.table(gold + "gld_FactSales").count()
returns_count_after = spark.table(gold + "gld_FactReturns").count()

results.append((
    "gld_FactSales (değişmemeli)",
    sales_count_before,
    sales_count_after,
    "PASS" if sales_count_before == sales_count_after else "FAIL"
))

results.append((
    "gld_FactReturns (değişmemeli)",
    returns_count_before,
    returns_count_after,
    "PASS" if returns_count_before == returns_count_after else "FAIL"
))

display(
    spark.createDataFrame(
        results,
        ["TableName", "Before_Count", "After_Count", "Status"]
    )
)

assert all(r[-1] == "PASS" for r in results), (
    "Gold doğrulamasında hata var."
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CRM KPI kontrolü
# Ödevde verilen beklenen değerlerle karşılaştıralım

lead_kpi = spark.table(gold + "gld_FactCRMLead").agg(
    F.count("*").alias("TotalLeads"),
    F.sum("IsConverted").alias("ConvertedLeads")
).first()

opp_kpi = spark.table(gold + "gld_FactCRMOpportunity").agg(
    F.count("*").alias("TotalOpportunities"),
    F.sum("IsWon").alias("WonOpportunities"),
    F.sum("IsLost").alias("LostOpportunities"),
    F.sum("IsOpen").alias("OpenOpportunities")
).first()

activity_count = spark.table(gold + "gld_FactCRMActivity").count()

conversion_rate = round(
    100 * lead_kpi["ConvertedLeads"] / lead_kpi["TotalLeads"], 2
)

# Kazanma oranı = Won / (Won + Lost), açık fırsatlar henüz sonuçlanmadığı için hesaba girmiyor
win_rate = round(
    100 * opp_kpi["WonOpportunities"]
    / (opp_kpi["WonOpportunities"] + opp_kpi["LostOpportunities"]), 2
)

kpis = [
    ("Total Leads", lead_kpi["TotalLeads"], 150),
    ("Converted Leads", lead_kpi["ConvertedLeads"], 100),
    ("Lead Conversion %", conversion_rate, 66.67),
    ("Total Opportunities", opp_kpi["TotalOpportunities"], 280),
    ("Won Opportunities", opp_kpi["WonOpportunities"], 200),
    ("Lost Opportunities", opp_kpi["LostOpportunities"], 40),
    ("Open Opportunities", opp_kpi["OpenOpportunities"], 40),
    ("Opportunity Win Rate %", win_rate, 83.33),
    ("CRM Activities", activity_count, 200)
]

display(
    spark.createDataFrame(
        [
            (name, float(actual), float(expected),
             "PASS" if abs(actual - expected) <= 0.01 else "FAIL")
            for name, actual, expected in kpis
        ],
        ["KPI", "Actual", "Expected", "Status"]
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### CRM ve Retail Sales analizi**</mark>

# CELL ********************

# Lead kaynağına göre dönüşüm ve gerçekleşen satış
# Hangi kaynaktan gelen müşteri daha çok satışa dönüyor, bakalım.

df_lead_gold = spark.table(gold + "gld_FactCRMLead")
df_opp_gold = spark.table(gold + "gld_FactCRMOpportunity")

lead_stats = (
    df_lead_gold
    .groupBy("LeadSource")
    .agg(
        F.count("*").alias("LeadCount"),
        F.sum("IsConverted").alias("ConvertedLeadCount")
    )
)

# Fırsatlara LeadSource bilgisini lead tablosundan alıyoruz
opp_stats = (
    df_opp_gold
    .join(
        df_lead_gold.dropDuplicates(["LeadID"]).select("LeadID", "LeadSource"),
        on="LeadID",
        how="left"
    )
    .groupBy("LeadSource")
    .agg(
        F.count("*").alias("OpportunityCount"),
        F.sum("IsWon").alias("WonCount"),
        F.sum("IsLost").alias("LostCount"),
        F.sum("RealizedSalesAmount").alias("RealizedSalesAmount")
    )
)

display(
    lead_stats
    .join(opp_stats, on="LeadSource", how="left")
    .withColumn(
        "ConversionRate",
        F.round(100 * F.col("ConvertedLeadCount") / F.col("LeadCount"), 2)
    )
    .withColumn(
        "WinRate",
        F.round(100 * F.col("WonCount") / (F.col("WonCount") + F.col("LostCount")), 2)
    )
    .orderBy(F.desc("RealizedSalesAmount"))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fırsat durumuna göre özet
# Kazanılan ve kaybedilen fırsatlar ortalama kaç günde kapanıyor, tutarlar nasıl dağılıyor?

display(
    df_opp_gold
    .groupBy("OpportunityStatus")
    .agg(
        F.count("*").alias("OpportunityCount"),
        F.round(F.avg("DaysToClose"), 1).alias("AvgDaysToClose"),
        F.sum("ExpectedAmount").alias("TotalExpectedAmount"),
        F.sum("RealizedSalesAmount").alias("TotalRealizedSalesAmount"),
        F.sum("NetRealizedAmount").alias("TotalNetRealizedAmount")
    )
    .orderBy("OpportunityStatus")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CRM üzerinden kazanılan satışların toplam satış içindeki payı

total_sales = spark.table(gold + "gld_FactSales").agg(
    F.sum("SalesAmount")
).first()[0]

crm_sales = df_opp_gold.agg(
    F.sum("RealizedSalesAmount")
).first()[0]

display(
    spark.createDataFrame(
        [(
            float(total_sales),
            float(crm_sales),
            round(100 * float(crm_sales) / float(total_sales), 2)
        )],
        ["TotalSalesAmount", "CRMRealizedSalesAmount", "CRMSharePercent"]
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
