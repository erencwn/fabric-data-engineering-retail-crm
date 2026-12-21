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
# META           "id": "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"
# META         },
# META         {
# META           "id": "e569f3e1-cb9e-47e3-8268-6c2c71bc8fd1"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_CRM_Lead to dbo.slv_CRM_Lead**</mark>

# CELL ********************

# Bronze lead tablosunu okuyalım

from pyspark.sql import functions as F

bronze = "`Miuul_Student_2`.MiuulLakeHouse_Bronze.dbo."
silver = "`Miuul_Student_2`.MiuulLakeHouse_Silver.dbo."

df_lead_bronze = spark.table(
    bronze + "bronze_CRM_Lead"
)

print("Bronze Row_Count:", df_lead_bronze.count())

display(df_lead_bronze.limit(10))
df_lead_bronze.printSchema()

# Üç CRM tablosunun veri kalitesi sonuçlarını burada toplayıp en sonda tek raporda göstereceğiz
dq_results = []


# Durum değerlerini karşılaştırırken küçük harf ve boşluksuz halini kullanıyoruz
# Böylece "Social Media", " social  media", "SOCIAL_MEDIA" hepsi aynı değer sayılıyor
def normalize_text(col_name):
    return F.lower(
        F.regexp_replace(F.col(col_name), r"[\s_-]", "")
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrolü
# LeadID tekrarı, boş anahtar, sayısal ve tarih tipleri, boş isim ve LeadSource / LeadStatus değerlerini kontrol edeceğiz.
# Converted olan lead'in mutlaka bir müşteriye bağlı olması lazım.

valid_sources = ["website", "socialmedia", "referral", "callcenter"]
valid_lead_status = ["converted", "open", "lost"]

dq_lead = df_lead_bronze.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("LeadID").alias("UniqueLeadCount"),

    F.sum(
        F.when(F.col("LeadID").isNull(), 1).otherwise(0)
    ).alias("NullKeyCount"),

    F.sum(
        F.when(
            (F.col("LeadID").isNotNull() & F.col("LeadID").cast("int").isNull()) |
            (F.col("CustomerID").isNotNull() & F.col("CustomerID").cast("int").isNull()),
            1
        ).otherwise(0)
    ).alias("InvalidNumberCount"),

    F.sum(
        F.when(
            F.col("LeadDate").isNotNull() &
            F.col("LeadDate").cast("date").isNull(),
            1
        ).otherwise(0)
    ).alias("InvalidDateCount"),

    F.sum(
        F.when(
            F.col("LeadName").isNull() |
            (F.length(F.trim("LeadName")) == 0),
            1
        ).otherwise(0)
    ).alias("EmptyNameCount"),

    F.sum(
        F.when(
            ~normalize_text("LeadSource").isin(valid_sources), 1
        ).otherwise(0)
    ).alias("InvalidSourceCount"),

    F.sum(
        F.when(
            ~normalize_text("LeadStatus").isin(valid_lead_status), 1
        ).otherwise(0)
    ).alias("InvalidStatusCount"),

    F.sum(
        F.when(
            (normalize_text("LeadStatus") == "converted") &
            F.col("CustomerID").isNull(),
            1
        ).otherwise(0)
    ).alias("ConvertedWithoutCustomerCount")
)

dq_lead = dq_lead.withColumn(
    "DuplicateLeadCount",
    F.col("Row_Count") - F.col("UniqueLeadCount")
)

display(dq_lead)

r = dq_lead.first()

dq_results += [
    ("CRM_Lead", "Duplicate LeadID", r["DuplicateLeadCount"]),
    ("CRM_Lead", "Null LeadID", r["NullKeyCount"]),
    ("CRM_Lead", "Invalid Numeric Value", r["InvalidNumberCount"]),
    ("CRM_Lead", "Invalid LeadDate", r["InvalidDateCount"]),
    ("CRM_Lead", "Empty LeadName", r["EmptyNameCount"]),
    ("CRM_Lead", "Invalid LeadSource", r["InvalidSourceCount"]),
    ("CRM_Lead", "Invalid LeadStatus", r["InvalidStatusCount"]),
    ("CRM_Lead", "Converted Without Customer", r["ConvertedWithoutCustomerCount"])
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile Silver dönüşümünü yapalım
# Metin alanlarındaki fazla boşlukları temizleyip durum değerlerini standart hale getireceğiz.
# Lead tarihinden de yıl / ay kolonlarını üreteceğiz.

# Not: Kaynak ve Silver kayıt sayıları eşleşmek zorunda.
# O yüzden hatalı satırları silmiyoruz, tanımsız bir değer gelirse olduğu gibi bırakıp raporda gösteriyoruz.

df_lead_silver = (
    df_lead_bronze

    .select(
        F.col("LeadID")
            .cast("int").alias("LeadID"),

        F.col("CustomerID")
            .cast("int").alias("CustomerID"),

        F.regexp_replace(
            F.trim(F.col("LeadName")),
            r"\s+", " "
        ).alias("LeadName"),

        F.trim(F.col("LeadSource"))
            .alias("LeadSource"),

        F.col("LeadDate")
            .cast("date").alias("LeadDate"),

        F.trim(F.col("LeadStatus"))
            .alias("LeadStatus")
    )

    # Boş string gelen isimleri NULL yapalım
    .withColumn(
        "LeadName",
        F.when(F.col("LeadName") == "", F.lit(None))
         .otherwise(F.col("LeadName"))
    )

    # LeadSource standardizasyonu
    .withColumn(
        "LeadSource",
        F.when(normalize_text("LeadSource") == "website", F.lit("Website"))
         .when(normalize_text("LeadSource") == "socialmedia", F.lit("Social Media"))
         .when(normalize_text("LeadSource") == "referral", F.lit("Referral"))
         .when(normalize_text("LeadSource") == "callcenter", F.lit("Call Center"))
         .otherwise(F.col("LeadSource"))
    )

    # LeadStatus standardizasyonu
    .withColumn(
        "LeadStatus",
        F.when(normalize_text("LeadStatus") == "converted", F.lit("Converted"))
         .when(normalize_text("LeadStatus") == "open", F.lit("Open"))
         .when(normalize_text("LeadStatus") == "lost", F.lit("Lost"))
         .otherwise(F.col("LeadStatus"))
    )

    # Yeni tarih alanları
    .withColumn("LeadYear", F.year("LeadDate"))
    .withColumn("LeadMonthNo", F.month("LeadDate"))
    .withColumn(
        "LeadYearMonth",
        F.date_format("LeadDate", "yyyy-MM")
    )
)

display(df_lead_silver.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosunu oluşturalım

# Yazma öncesi kayıt kontrolü
assert df_lead_silver.count() == df_lead_bronze.count(), (
    "CRM_Lead: Bronze ve Silver kayıt sayıları farklı."
)

# Silver varsayılan Lakehouse olmalı
(
    df_lead_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_CRM_Lead")
)

print("slv_CRM_Lead başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol edelim
df_lead_check = spark.table(
    silver + "slv_CRM_Lead"
)

display(
    df_lead_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("LeadID").alias("UniqueLeadCount"),
        F.countDistinct("CustomerID").alias("CustomerCount"),
        F.min("LeadDate").alias("MinLeadDate"),
        F.max("LeadDate").alias("MaxLeadDate")
    )
)

# Durum ve kaynak dağılımını inceleyelim
display(
    df_lead_check
    .groupBy("LeadStatus", "LeadSource")
    .agg(F.count("*").alias("LeadCount"))
    .orderBy("LeadStatus", "LeadSource")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_CRM_Opportunity to dbo.slv_CRM_Opportunity**</mark>

# CELL ********************

# Bronze fırsat tablosunu okuyalım

from pyspark.sql import functions as F

df_opp_bronze = spark.table(
    bronze + "bronze_CRM_Opportunity"
)

print("Bronze Row_Count:", df_opp_bronze.count())

display(df_opp_bronze.limit(10))
df_opp_bronze.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrolü
# OpportunityID tekrarı, ID / tutar / tarih tipleri, durum değerleri ve OrderID kurallarını kontrol edeceğiz.
# Kural: Kazanılmayan (Lost / Open) fırsatta OrderID boş olmalı.
# Tersini de kontrol ediyoruz: Won olan fırsatın OrderID'si dolu olmalı.

valid_opp_status = ["won", "lost", "open"]

is_won = normalize_text("OpportunityStatus") == "won"

dq_opp = df_opp_bronze.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("OpportunityID").alias("UniqueOpportunityCount"),

    F.sum(
        F.when(F.col("OpportunityID").isNull(), 1).otherwise(0)
    ).alias("NullKeyCount"),

    F.sum(
        F.when(
            (F.col("OpportunityID").isNotNull() & F.col("OpportunityID").cast("int").isNull()) |
            (F.col("LeadID").isNotNull() & F.col("LeadID").cast("int").isNull()) |
            (F.col("CustomerID").isNotNull() & F.col("CustomerID").cast("int").isNull()) |
            (F.col("OrderID").isNotNull() & F.col("OrderID").cast("bigint").isNull()),
            1
        ).otherwise(0)
    ).alias("InvalidNumberCount"),

    F.sum(
        F.when(
            (F.col("CreatedDate").isNotNull() & F.col("CreatedDate").cast("date").isNull()) |
            (F.col("ClosedDate").isNotNull() & F.col("ClosedDate").cast("date").isNull()),
            1
        ).otherwise(0)
    ).alias("InvalidDateCount"),

    F.sum(
        F.when(
            (F.col("ExpectedAmount").isNotNull() & F.col("ExpectedAmount").cast("decimal(18,2)").isNull()) |
            (F.col("ExpectedAmount") < 0),
            1
        ).otherwise(0)
    ).alias("InvalidAmountCount"),

    F.sum(
        F.when(
            ~normalize_text("OpportunityStatus").isin(valid_opp_status), 1
        ).otherwise(0)
    ).alias("InvalidStatusCount"),

    F.sum(
        F.when(
            ~F.coalesce(is_won, F.lit(False)) &
            F.col("OrderID").isNotNull(),
            1
        ).otherwise(0)
    ).alias("NonWonWithOrderIDCount"),

    F.sum(
        F.when(
            is_won & F.col("OrderID").isNull(), 1
        ).otherwise(0)
    ).alias("WonWithoutOrderIDCount"),

    F.sum(
        F.when(
            F.col("ClosedDate") < F.col("CreatedDate"), 1
        ).otherwise(0)
    ).alias("ClosedBeforeCreatedCount")
)

dq_opp = dq_opp.withColumn(
    "DuplicateOpportunityCount",
    F.col("Row_Count") - F.col("UniqueOpportunityCount")
)

display(dq_opp)

r = dq_opp.first()

dq_results += [
    ("CRM_Opportunity", "Duplicate OpportunityID", r["DuplicateOpportunityCount"]),
    ("CRM_Opportunity", "Null OpportunityID", r["NullKeyCount"]),
    ("CRM_Opportunity", "Invalid Numeric Value", r["InvalidNumberCount"]),
    ("CRM_Opportunity", "Invalid Date", r["InvalidDateCount"]),
    ("CRM_Opportunity", "Invalid ExpectedAmount", r["InvalidAmountCount"]),
    ("CRM_Opportunity", "Invalid OpportunityStatus", r["InvalidStatusCount"]),
    ("CRM_Opportunity", "Non-Won With OrderID", r["NonWonWithOrderIDCount"]),
    ("CRM_Opportunity", "Won Without OrderID", r["WonWithoutOrderIDCount"]),
    ("CRM_Opportunity", "ClosedDate Before CreatedDate", r["ClosedBeforeCreatedCount"])
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile Silver dönüşümünü yapalım
# Tipleri düzeltip durum değerlerini standartlaştıracağız.
# Fırsatın kaç günde kapandığını ve oluşturma tarihinden yıl / ay kolonlarını ekleyeceğiz.

df_opp_silver = (
    df_opp_bronze

    .select(
        F.col("OpportunityID")
            .cast("int").alias("OpportunityID"),

        F.col("LeadID")
            .cast("int").alias("LeadID"),

        F.col("CustomerID")
            .cast("int").alias("CustomerID"),

        F.col("CreatedDate")
            .cast("date").alias("CreatedDate"),

        F.col("ExpectedAmount")
            .cast("decimal(18,2)").alias("ExpectedAmount"),

        F.trim(F.col("OpportunityStatus"))
            .alias("OpportunityStatus"),

        # Kaynakta OrderID BIGINT, aynı şekilde bırakıyoruz
        F.col("OrderID")
            .cast("bigint").alias("OrderID"),

        F.col("ClosedDate")
            .cast("date").alias("ClosedDate")
    )

    # OpportunityStatus standardizasyonu
    .withColumn(
        "OpportunityStatus",
        F.when(normalize_text("OpportunityStatus") == "won", F.lit("Won"))
         .when(normalize_text("OpportunityStatus") == "lost", F.lit("Lost"))
         .when(normalize_text("OpportunityStatus") == "open", F.lit("Open"))
         .otherwise(F.col("OpportunityStatus"))
    )

    # Fırsatın kapanma süresi (açık fırsatlarda NULL kalır)
    .withColumn(
        "DaysToClose",
        F.datediff("ClosedDate", "CreatedDate")
    )

    # Yeni tarih alanları
    .withColumn("CreatedYear", F.year("CreatedDate"))
    .withColumn("CreatedMonthNo", F.month("CreatedDate"))
    .withColumn(
        "CreatedYearMonth",
        F.date_format("CreatedDate", "yyyy-MM")
    )
)

display(df_opp_silver.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosunu oluşturalım

# Kayıt ve tutar mutabakatı
assert df_opp_silver.count() == df_opp_bronze.count(), (
    "CRM_Opportunity: Bronze ve Silver kayıt sayıları farklı."
)

assert (
    df_opp_silver.agg(F.sum("ExpectedAmount")).first()[0]
    == df_opp_bronze.agg(F.sum("ExpectedAmount")).first()[0]
), "ExpectedAmount toplamı değişti."

# Silver varsayılan Lakehouse olmalı
(
    df_opp_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_CRM_Opportunity")
)

print("slv_CRM_Opportunity başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol edelim
df_opp_check = spark.table(
    silver + "slv_CRM_Opportunity"
)

display(
    df_opp_check.agg(
        F.count("*").alias("Row_Count"),
        F.countDistinct("OpportunityID").alias("UniqueOpportunityCount"),
        F.countDistinct("OrderID").alias("OrderCount"),
        F.sum("ExpectedAmount").alias("TotalExpectedAmount"),
        F.avg("DaysToClose").alias("AvgDaysToClose")
    )
)

# Durum dağılımı ve OrderID doluluğu
display(
    df_opp_check
    .groupBy("OpportunityStatus")
    .agg(
        F.count("*").alias("OpportunityCount"),
        F.count("OrderID").alias("WithOrderID"),
        F.sum("ExpectedAmount").alias("ExpectedAmount")
    )
    .orderBy("OpportunityStatus")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### dbo.bronze_CRM_Activity to dbo.slv_CRM_Activity**</mark>

# CELL ********************

# Bronze aktivite tablosunu okuyalım

from pyspark.sql import functions as F

df_activity_bronze = spark.table(
    bronze + "bronze_CRM_Activity"
)

print("Bronze Row_Count:", df_activity_bronze.count())

display(df_activity_bronze.limit(10))
df_activity_bronze.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Veri kalitesi kontrolü
# ActivityID tekrarı, sayısal ve tarih tipleri, ActivityType ve ActivityResult değerlerini kontrol edeceğiz.

valid_activity_types = ["call", "email"]
valid_activity_results = ["completed", "followup"]

dq_activity = df_activity_bronze.agg(
    F.count("*").alias("Row_Count"),

    F.countDistinct("ActivityID").alias("UniqueActivityCount"),

    F.sum(
        F.when(F.col("ActivityID").isNull(), 1).otherwise(0)
    ).alias("NullKeyCount"),

    F.sum(
        F.when(
            (F.col("ActivityID").isNotNull() & F.col("ActivityID").cast("int").isNull()) |
            (F.col("CustomerID").isNotNull() & F.col("CustomerID").cast("int").isNull()),
            1
        ).otherwise(0)
    ).alias("InvalidNumberCount"),

    F.sum(
        F.when(
            F.col("ActivityDate").isNotNull() &
            F.col("ActivityDate").cast("date").isNull(),
            1
        ).otherwise(0)
    ).alias("InvalidDateCount"),

    F.sum(
        F.when(
            ~normalize_text("ActivityType").isin(valid_activity_types), 1
        ).otherwise(0)
    ).alias("InvalidTypeCount"),

    F.sum(
        F.when(
            ~normalize_text("ActivityResult").isin(valid_activity_results), 1
        ).otherwise(0)
    ).alias("InvalidResultCount")
)

dq_activity = dq_activity.withColumn(
    "DuplicateActivityCount",
    F.col("Row_Count") - F.col("UniqueActivityCount")
)

display(dq_activity)

r = dq_activity.first()

dq_results += [
    ("CRM_Activity", "Duplicate ActivityID", r["DuplicateActivityCount"]),
    ("CRM_Activity", "Null ActivityID", r["NullKeyCount"]),
    ("CRM_Activity", "Invalid Numeric Value", r["InvalidNumberCount"]),
    ("CRM_Activity", "Invalid ActivityDate", r["InvalidDateCount"]),
    ("CRM_Activity", "Invalid ActivityType", r["InvalidTypeCount"]),
    ("CRM_Activity", "Invalid ActivityResult", r["InvalidResultCount"])
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PySpark ile Silver dönüşümünü yapalım

df_activity_silver = (
    df_activity_bronze

    .select(
        F.col("ActivityID")
            .cast("int").alias("ActivityID"),

        F.col("CustomerID")
            .cast("int").alias("CustomerID"),

        F.col("ActivityDate")
            .cast("date").alias("ActivityDate"),

        F.trim(F.col("ActivityType"))
            .alias("ActivityType"),

        F.trim(F.col("ActivityResult"))
            .alias("ActivityResult")
    )

    # ActivityType standardizasyonu
    .withColumn(
        "ActivityType",
        F.when(normalize_text("ActivityType") == "call", F.lit("Call"))
         .when(normalize_text("ActivityType") == "email", F.lit("Email"))
         .otherwise(F.col("ActivityType"))
    )

    # ActivityResult standardizasyonu ("Follow-Up", "followup" vs. hepsi Follow Up olsun)
    .withColumn(
        "ActivityResult",
        F.when(normalize_text("ActivityResult") == "completed", F.lit("Completed"))
         .when(normalize_text("ActivityResult") == "followup", F.lit("Follow Up"))
         .otherwise(F.col("ActivityResult"))
    )

    # Yeni tarih alanları
    .withColumn("ActivityYear", F.year("ActivityDate"))
    .withColumn("ActivityMonthNo", F.month("ActivityDate"))
    .withColumn(
        "ActivityYearMonth",
        F.date_format("ActivityDate", "yyyy-MM")
    )
)

display(df_activity_silver.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver Delta tablosunu oluşturalım

# Yazma öncesi kayıt kontrolü
assert df_activity_silver.count() == df_activity_bronze.count(), (
    "CRM_Activity: Bronze ve Silver kayıt sayıları farklı."
)

# Silver varsayılan Lakehouse olmalı
(
    df_activity_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_CRM_Activity")
)

print("slv_CRM_Activity başarıyla oluşturuldu.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Sonuçları kontrol edelim
df_activity_check = spark.table(
    silver + "slv_CRM_Activity"
)

display(
    df_activity_check
    .groupBy("ActivityType", "ActivityResult")
    .agg(F.count("*").alias("ActivityCount"))
    .orderBy("ActivityType", "ActivityResult")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### CRM Silver genel doğrulama**</mark>

# CELL ********************

# Her CRM tablosu için Bronze / Silver kayıt sayılarını, Primary Key tekrarlarını ve NULL anahtarları kontrol edelim.

from pyspark.sql import functions as F

tables = [
    ("CRM_Lead", "LeadID", 150),
    ("CRM_Opportunity", "OpportunityID", 280),
    ("CRM_Activity", "ActivityID", 200)
]

results = []

for table_name, primary_key, expected_count in tables:

    bronze_table = bronze + "bronze_" + table_name
    silver_table = silver + "slv_" + table_name

    bronze_count = spark.table(bronze_table).count()

    df = spark.table(silver_table)

    silver_count = df.count()

    duplicate_count = (
        silver_count
        - df.select(primary_key).distinct().count()
    )

    null_key_count = df.filter(
        F.col(primary_key).isNull()
    ).count()

    if (
        bronze_count == silver_count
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

# Kaynak ve Silver kayıt sayıları mutlaka eşleşmeli
assert all(r[2] == r[3] for r in results), (
    "Bronze ve Silver kayıt sayıları eşleşmiyor."
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Referans bütünlüğü kontrolü
# Bu kontrolle şu soruları cevaplayacağız:
# - Fırsatlardaki LeadID'ler lead tablosunda var mı?
# - Fırsatın müşterisi ile bağlı olduğu lead'in müşterisi aynı mı?
# - CRM tablolarındaki CustomerID'ler mevcut müşteri boyutunda var mı?
# - CRM tarihleri tarih boyutunda var mı?

leads = spark.table(silver + "slv_CRM_Lead")
opps = spark.table(silver + "slv_CRM_Opportunity")
activities = spark.table(silver + "slv_CRM_Activity")
customers = spark.table(silver + "slv_DimCustomer")
dates = spark.table(silver + "slv_DimDate")

checks = [
    (
        "Opportunity - Lead",
        opps.select("LeadID"),
        leads.select("LeadID"),
        "LeadID"
    ),
    (
        "Lead - Customer",
        leads.filter(F.col("CustomerID").isNotNull()).select("CustomerID"),
        customers.select("CustomerID"),
        "CustomerID"
    ),
    (
        "Opportunity - Customer",
        opps.select("CustomerID"),
        customers.select("CustomerID"),
        "CustomerID"
    ),
    (
        "Activity - Customer",
        activities.select("CustomerID"),
        customers.select("CustomerID"),
        "CustomerID"
    ),
    (
        "Lead - Date",
        leads.select(F.col("LeadDate").alias("Date")),
        dates.select("Date"),
        "Date"
    ),
    (
        "Opportunity - CreatedDate",
        opps.select(F.col("CreatedDate").alias("Date")),
        dates.select("Date"),
        "Date"
    ),
    (
        "Opportunity - ClosedDate",
        opps.filter(F.col("ClosedDate").isNotNull()).select(F.col("ClosedDate").alias("Date")),
        dates.select("Date"),
        "Date"
    ),
    (
        "Activity - Date",
        activities.select(F.col("ActivityDate").alias("Date")),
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

# Lead eşleşmesinin ikinci kısmı: fırsat ile lead'in müşterisi tutuyor mu?
customer_mismatch = (
    opps
    .join(
        leads
        .dropDuplicates(["LeadID"])
        .select("LeadID", F.col("CustomerID").alias("LeadCustomerID")),
        on="LeadID",
        how="inner"
    )
    .filter(
        F.col("LeadCustomerID").isNotNull() &
        (F.col("LeadCustomerID") != F.col("CustomerID"))
    )
    .count()
)

ri_results.append(
    ("Opportunity - Lead Customer Match", customer_mismatch)
)

display(
    spark.createDataFrame(
        ri_results,
        ["Relationship", "Missing_References"]
    )
)

dq_results += [
    ("Referential", name, missing) for name, missing in ri_results
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## <mark>**##### CRM veri kalitesi raporu**</mark>

# CELL ********************

# Tüm kontrollerin sonucunu tek tabloda toplayalım ve Silver'a yazalım
# Hatalı satırları silmediğimiz için problemleri buradan takip ediyoruz

df_dq_report = (
    spark.createDataFrame(
        [(t, c, int(e)) for t, c, e in dq_results],
        ["TableName", "CheckName", "ErrorCount"]
    )
    .withColumn(
        "Status",
        F.when(F.col("ErrorCount") == 0, F.lit("PASS"))
         .otherwise(F.lit("FAIL"))
    )
    .withColumn("CheckDate", F.current_timestamp())
)

display(df_dq_report)

# Silver varsayılan Lakehouse olmalı
(
    df_dq_report.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dbo.slv_CRM_DQ_Report")
)

fail_count = df_dq_report.filter(F.col("Status") == "FAIL").count()

print("Toplam kontrol:", df_dq_report.count())
print("Hata bulunan kontrol:", fail_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
