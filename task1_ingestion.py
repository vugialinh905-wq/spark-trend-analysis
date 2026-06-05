from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, to_timestamp

# ── Khởi tạo Spark ──────────────────────────────────
spark = SparkSession.builder \
    .appName("Task1 - Data Ingestion - Trend Analysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("   TASK 1 — DATA INGESTION")
print("   Online Retail Dataset - Trend Analysis")
print("=" * 60)

# ── BƯỚC 1: Load Dataset ─────────────────────────────
print("\n[1] LOADING DATASET...")
df = spark.read.csv(
    "data/OnlineRetail.csv",
    header=True,
    inferSchema=True
)
print(f"    ✓ Total records loaded : {df.count():,}")
print(f"    ✓ Total columns        : {len(df.columns)}")

# ── BƯỚC 2: Schema ───────────────────────────────────
print("\n[2] DATASET SCHEMA:")
df.printSchema()

# ── BƯỚC 3: Xem dữ liệu mẫu ─────────────────────────
print("\n[3] SAMPLE DATA (first 5 rows):")
df.show(5, truncate=False)

# ── BƯỚC 4: Kiểm tra null ────────────────────────────
print("\n[4] NULL VALUES CHECK:")
null_counts = df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in df.columns
])
null_counts.show()

# ── BƯỚC 5: Làm sạch dữ liệu ────────────────────────
print("\n[5] CLEANING DATA...")
df_clean = df.dropna(subset=["CustomerID", "InvoiceDate"])
df_clean = df_clean.filter(col("Quantity") > 0)
df_clean = df_clean.filter(col("UnitPrice") > 0)
df_clean = df_clean.filter(~col("InvoiceNo").startswith("C"))

before = df.count()
after  = df_clean.count()
print(f"    ✓ Before cleaning : {before:,} records")
print(f"    ✓ After cleaning  : {after:,} records")
print(f"    ✓ Removed         : {before - after:,} records")

# ── BƯỚC 6: Thêm cột Revenue ─────────────────────────
print("\n[6] ADDING REVENUE COLUMN...")
df_clean = df_clean.withColumn(
    "Revenue",
    col("Quantity") * col("UnitPrice")
)
print("    ✓ Revenue = Quantity x UnitPrice")

# ── BƯỚC 7: Thống kê tổng quan ───────────────────────
print("\n[7] BASIC STATISTICS:")
df_clean.select("Quantity", "UnitPrice", "Revenue") \
    .describe().show()

# ── BƯỚC 8: Phân phối theo Country ──────────────────
print("\n[8] TOP 5 COUNTRIES BY ORDERS:")
df_clean.groupBy("Country") \
    .count() \
    .orderBy("count", ascending=False) \
    .show(5)

# ── BƯỚC 9: Lưu cleaned data ─────────────────────────
print("\n[9] SAVING CLEANED DATA...")
df_clean.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("data/cleaned_retail")
print("    ✓ Saved to data/cleaned_retail/")

print("\n" + "=" * 60)
print("   TASK 1 COMPLETED SUCCESSFULLY!")
print("   Dataset ready for Task 2 - Data Processing")
print("=" * 60)

spark.stop()
