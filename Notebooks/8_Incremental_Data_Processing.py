# Databricks notebook source
# MAGIC %md
# MAGIC  08 - Incremental Data Processing
# MAGIC
# MAGIC Demonstrates incremental loading patterns with Delta Lake

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit, max as spark_max, sha2, concat_ws, to_date
from pyspark.sql.types import TimestampType
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC  1. Get Last Processed Timestamp

# COMMAND ----------

def get_last_processed_timestamp(table_name, timestamp_column):
    """
    Get the last processed timestamp for incremental loading
    """
    try:
        result = spark.sql(f"""
            SELECT MAX({timestamp_column}) as last_timestamp
            FROM {table_name}
        """).collect()[0]['last_timestamp']
        
        return result if result else "1970-01-01 00:00:00"
    except Exception as e:
        print(f"Table {table_name} not found or error: {e}")
        return "1970-01-01 00:00:00"

# COMMAND ----------

 # Get watermark
last_ingestion = get_last_processed_timestamp("main.bronze.orders", "ingestion_timestamp")
print(f"Last ingestion timestamp: {last_ingestion}")

# COMMAND ----------

# MAGIC %md
# MAGIC  2. Simulate New Data Arrival

# COMMAND ----------

print(" SIMULATING NEW DATA ")

#  For demo, select some sample orders
df_new_orders = spark.sql("""
    SELECT
        InvoiceNo,
        StockCode,
        Description,
        Quantity,
        InvoiceDate,
        UnitPrice,
        CustomerID,
        Country
    FROM main.bronze.orders
    WHERE InvoiceNo IN ('536365', '536366', '536367')
    LIMIT 10
""")

print(f"Simulated new orders: {df_new_orders.count()}")
df_new_orders.display()

# COMMAND ----------

# MAGIC %md
# MAGIC  3. Incremental Bronze Load

# COMMAND ----------

from pyspark.sql.functions import monotonically_increasing_id, current_date

#  Add bronze metadata
df_new_bronze = df_new_orders\
    .withColumn("ingestion_timestamp", current_timestamp())\
    .withColumn("source_file", lit("simulated_incremental_data.csv"))\
    .withColumn("source_type", lit("incremental"))\
    .withColumn("ingestion_date", current_date())\
    .withColumn("bronze_record_id", monotonically_increasing_id())

print(f"New bronze records: {df_new_bronze.count()}")
df_new_bronze.display()

# COMMAND ----------

#  Append to bronze (incremental load)
df_new_bronze.write.format("delta")\
    .mode("append")\
    .saveAsTable("main.bronze.orders")

print("Incremental data appended to Bronze")

# COMMAND ----------

#  Verify
current_count = spark.sql("SELECT COUNT(*) as count FROM main.bronze.orders").collect()[0]['count']
print(f"Current bronze record count: {current_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC  4. SCD Type 2 - Customer Dimension

# COMMAND ----------

print(" SCD TYPE 2 EXAMPLE ")

#  Simulate customer update (country change)
df_customer_update = spark.createDataFrame([
    ("12346", "GERMANY", "EU")
], ["customer_id", "country", "country_category"])

print("Simulated customer update:")
df_customer_update.display()

# COMMAND ----------

#  Prepare incoming customer data
df_incoming = df_customer_update\
    .withColumn("row_hash", sha2(concat_ws("|", col("customer_id"), col("country")), 256))\
    .withColumn("is_active", lit(True))\
    .withColumn("silver_processed_timestamp", current_timestamp())\
    .withColumn("start_date", to_date(current_timestamp()))\
    .withColumn("end_date", lit(None).cast(TimestampType()))

df_incoming.display()

# COMMAND ----------

#  Check current state
print(" BEFORE SCD Type 2 Update ")
spark.sql("""
    SELECT customer_id, country, is_active, start_date, end_date, row_hash
    FROM main.silver.customers
    WHERE customer_id = '12346'
    ORDER BY start_date DESC
""").display()

# COMMAND ----------

#  Apply SCD Type 2 using Delta MERGE
deltaTable = DeltaTable.forName(spark, "main.silver.customers")

#  Step 1: Expire old records
deltaTable.alias("target").merge(
    df_incoming.alias("source"),
    "target.customer_id = source.customer_id"
).whenMatchedUpdate(
    condition = "target.row_hash != source.row_hash AND target.is_active = TRUE",
    set = {
        "is_active": lit(False),
        "end_date": current_timestamp()
    }
).execute()

print("Old records expired")

# COMMAND ----------

#  Step 2: Insert new version
 #Find records that changed
changed_records = df_incoming.alias("source")\
    .join(
        deltaTable.toDF().alias("target"),
        (col("source.customer_id") == col("target.customer_id")) &
        (col("source.row_hash") != col("target.row_hash")) &
        (col("target.is_active") == False),
        "inner"
    )\
    .select("source.*")

if changed_records.count() > 0:
    changed_records.write.format("delta")\
        .mode("append")\
        .saveAsTable("main.silver.customers")
    print("New version inserted")
else:
    print("No changes detected")

# COMMAND ----------

#  Check after update
print(" AFTER SCD Type 2 Update ")
spark.sql("""
    SELECT customer_id, country, is_active, start_date, end_date, row_hash
    FROM main.silver.customers
    WHERE customer_id = '12346'
    ORDER BY start_date DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  5. Delta Time Travel

# COMMAND ----------

print(" DELTA TIME TRAVEL ")

#  Show table history
print("Table History:")
spark.sql("DESCRIBE HISTORY main.silver.customers LIMIT 10").display()

# COMMAND ----------

#  Query version 0 (original)
print(" VERSION 0 (Original) ")
df_version_0 = spark.read.format("delta")\
    .option("versionAsOf", 0)\
    .table("main.silver.customers")

df_version_0.filter(col("customer_id") == "12346").display()

# COMMAND ----------

 # Query current version
print(" CURRENT VERSION ")
spark.sql("""
    SELECT *
    FROM main.silver.customers
    WHERE customer_id = '12346'
    ORDER BY start_date DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  6. MERGE (Upsert) Pattern

# COMMAND ----------

print(" MERGE/UPSERT EXAMPLE ")

#  Simulate order corrections
df_order_corrections = spark.sql("""
    SELECT *
    FROM main.silver.orders
    WHERE order_id = '536365'
    LIMIT 1
""")

df_order_corrections = df_order_corrections.withColumn("total_amount", lit(1100.50))

print("Order corrections:")
df_order_corrections.display()

# COMMAND ----------

# DBTITLE 1,Untitled
#  Use MERGE for upsert
deltaTable = DeltaTable.forName(spark, "main.silver.orders")

deltaTable.alias("target").merge(
    df_order_corrections.alias("source"),
    "target.order_id = source.order_id"
).whenMatchedUpdate(
    set = {
        "total_amount": "source.total_amount",
        "silver_processed_timestamp": "2026-01-10"
    }
).whenNotMatchedInsertAll( 
).execute()

print("Merge/Upsert completed")

# COMMAND ----------

#  Verify the update
spark.sql("""
    SELECT order_id, customer_id, total_amount, line_item_count, silver_processed_timestamp
    FROM main.silver.orders
    WHERE order_id = '536365'
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  7. Incremental Processing Function

# COMMAND ----------

def process_incremental_silver(bronze_table, silver_table, silver_watermark_column, bronze_watermark_column):
    """
    Process incremental data from Bronze to Silver
    """
    #  Get last processed timestamp
    last_processed = get_last_processed_timestamp(silver_table, silver_watermark_column)

    print(f"Processing records after: {last_processed}")
    
    #  Read only new records
    df_new = spark.table(bronze_table)\
        .filter(col(bronze_watermark_column) > lit(last_processed))
    
    new_count = df_new.count()
    print(f"New records found: {new_count}")
    
    if new_count > 0:
        #  Apply transformations
        df_processed = df_new\
            .withColumn("silver_processed_timestamp", current_timestamp())
        
        #  Append to Silver
        df_processed.write.format("delta")\
            .mode("append")\
            .option("mergeSchema", "true")\
            .saveAsTable(silver_table)
        
        print(f"Processed {new_count} records to Silver")
    else:
        print("No new records to process")
    
    return new_count

# COMMAND ----------

 # Example usage (commented out to avoid duplicate processing)
process_incremental_silver("main.bronze.orders", "main.silver.orders", "silver_processed_timestamp", "ingestion_timestamp")

# COMMAND ----------

# MAGIC %md
# MAGIC  8. Monitoring Incremental Loads

# COMMAND ----------

print(" INCREMENTAL LOAD METRICS ")

df_load_metrics = spark.sql("""
    SELECT
        CURRENT_TIMESTAMP() as load_timestamp,
        'Bronze to Silver' as pipeline_stage,
        COUNT(*) as records_processed,
        MAX(ingestion_timestamp) as max_watermark
    FROM main.bronze.orders
    WHERE ingestion_date = CURRENT_DATE()
""")

df_load_metrics.display()

# COMMAND ----------

#  Save to monitoring
df_load_metrics.write.format("delta")\
    .mode("append")\
    .saveAsTable("main.monitoring.incremental_load_metrics")

print("Load metrics saved")

# COMMAND ----------

# MAGIC %md
# MAGIC  9. Vacuum Old Versions

# COMMAND ----------

# DBTITLE 1,Untitled
print(" VACUUM DEMONSTRATION ")

 # Enable vacuum with shorter retention (for demo)-- not available in free
# spark.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false") 

 # Vacuum files older than 0 hours (DEMO ONLY - NOT FOR PRODUCTION!)
 # In production, use default 7 days (168 hours)
print("Vacuuming old files...")

#  For production, use:
# spark.sql("VACUUM main.silver.customers RETAIN 168 HOURS")

#  For demo (shorter retention):
# spark.sql("VACUUM main.silver.customers RETAIN 0 HOURS")

print("Vacuum completed")

# COMMAND ----------

 # Re-enable retention check
# spark.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = true")

# COMMAND ----------

# MAGIC %md
# MAGIC  10. Watermark Tracking Table

# COMMAND ----------

print(" WATERMARK TRACKING ")

#  Create watermark tracking table
spark.sql("""
    CREATE TABLE IF NOT EXISTS main.monitoring.watermarks (
        table_name STRING,
        watermark_column STRING,
        last_value TIMESTAMP,
        updated_timestamp TIMESTAMP
    )
    USING DELTA
""")

 # Update watermark
spark.sql("""
    MERGE INTO main.monitoring.watermarks target
    USING (
        SELECT 
            'main.bronze.orders' as table_name,
            'ingestion_timestamp' as watermark_column,
            MAX(ingestion_timestamp) as last_value,
            CURRENT_TIMESTAMP() as updated_timestamp
        FROM main.bronze.orders
    ) source
    ON target.table_name = source.table_name 
    AND target.watermark_column = source.watermark_column
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

#  View watermarks
spark.sql("SELECT * FROM main.monitoring.watermarks").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  Summary

# COMMAND ----------

print("""
═══════════════════════════════════════════════════════
INCREMENTAL PROCESSING DEMONSTRATED
═══════════════════════════════════════════════════════

Key Patterns Implemented:
Watermark-based incremental loading
SCD Type 2 for dimension changes
Delta Time Travel for auditing
MERGE/Upsert for corrections
Incremental processing functions
Load metrics tracking
Vacuum for cleanup
Watermark tracking

Best Practices:
Always track watermarks
Use SCD Type 2 for auditable changes
Leverage Delta Time Travel for debugging
Monitor incremental load metrics
Vacuum with appropriate retention

Next: Run 09_Master_Pipeline.py for full orchestration
═══════════════════════════════════════════════════════
""")

# COMMAND ----------


