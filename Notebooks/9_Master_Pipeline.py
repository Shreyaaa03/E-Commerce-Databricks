# Databricks notebook source
# MAGIC %md
# MAGIC  09 - Master Pipeline Orchestration
# MAGIC
# MAGIC Runs entire end-to-end pipeline

# COMMAND ----------

from datetime import datetime
import time

# COMMAND ----------

# MAGIC %md
# MAGIC  Pipeline Configuration

# COMMAND ----------

PIPELINE_CONFIG = {
    "pipeline_name": "E-Commerce Data Pipeline",
    "version": "1.0.0",
    "timeout_seconds": 3600,
    "notebooks": {
        "bronze_ingestion": "1_Bronze_Import_Kaggle_Data",
        "bronze_extract": "2_Bronze_Extract_Dimensions",
        "silver_transform": "3_Silver_Data_Transformation",
        "gold_dimensions": "4_Gold_Dimensions",
        "gold_facts": "5_Gold_Facts",
        "gold_aggregates": "6_Gold_Aggregates"
    }
}

print(f"""
═══════════════════════════════════════════════════════
STARTING PIPELINE
═══════════════════════════════════════════════════════
Pipeline: {PIPELINE_CONFIG['pipeline_name']}
Version: {PIPELINE_CONFIG['version']}
Start Time: {datetime.now()}
═══════════════════════════════════════════════════════
""")

pipeline_start = time.time()
execution_log = []

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 1: Bronze Ingestion

# COMMAND ----------

print("" + "="*60)
print("STEP 1: BRONZE INGESTION")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['bronze_ingestion'], 600)
    duration = time.time() - step_start
    bronze_count = spark.sql("SELECT COUNT(*) FROM main.bronze.orders").collect()[0][0]
    execution_log.append(f"Bronze Ingestion: SUCCESS ({duration:.1f}s, {bronze_count:,} records)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Bronze Ingestion: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 2: Bronze Extraction

# COMMAND ----------

print("" + "="*60)
print("STEP 2: BRONZE EXTRACTION")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['bronze_extract'], 600)
    duration = time.time() - step_start
    execution_log.append(f"Bronze Extraction: SUCCESS ({duration:.1f}s)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Bronze Extraction: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 3: Silver Transformation

# COMMAND ----------

print("" + "="*60)
print("STEP 3: SILVER TRANSFORMATION")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['silver_transform'], 900)
    duration = time.time() - step_start
    silver_count = spark.sql("SELECT COUNT(*) FROM main.silver.orders").collect()[0][0]
    execution_log.append(f"Silver Transformation: SUCCESS ({duration:.1f}s, {silver_count:,} records)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Silver Transformation: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 4: Gold Dimensions

# COMMAND ----------

print("" + "="*60)
print("STEP 4: GOLD DIMENSIONS (Star Schema)")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['gold_dimensions'], 600)
    duration = time.time() - step_start
    dim_count = spark.sql("""
        SELECT 
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_customer) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_product) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_date) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_location) as total
    """).collect()[0][0]
    execution_log.append(f"Gold Dimensions: SUCCESS ({duration:.1f}s, {dim_count:,} records)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Gold Dimensions: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 5: Gold Facts

# COMMAND ----------

print("" + "="*60)
print("STEP 5: GOLD FACTS (Star Schema)")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['gold_facts'], 900)
    duration = time.time() - step_start
    fact_count = spark.sql("""
        SELECT 
            (SELECT COUNT(*) FROM main.gold_facts.fact_orders) +
            (SELECT COUNT(*) FROM main.gold_facts.fact_order_items) as total
    """).collect()[0][0]
    execution_log.append(f"Gold Facts: SUCCESS ({duration:.1f}s, {fact_count:,} records)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Gold Facts: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Step 6: Gold Aggregates

# COMMAND ----------

print("" + "="*60)
print("STEP 6: GOLD AGGREGATES (Analytics)")
print("="*60)

step_start = time.time()
try:
    dbutils.notebook.run(PIPELINE_CONFIG['notebooks']['gold_aggregates'], 600)
    duration = time.time() - step_start
    execution_log.append(f"Gold Aggregates: SUCCESS ({duration:.1f}s)")
    print(f"Completed in {duration:.1f}s")
except Exception as e:
    execution_log.append(f"✗ Gold Aggregates: FAILED - {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC  Pipeline Summary

# COMMAND ----------

pipeline_duration = time.time() - pipeline_start

print(f"""
═══════════════════════════════════════════════════════
PIPELINE COMPLETE 
═══════════════════════════════════════════════════════
Status: SUCCESS
Total Duration: {pipeline_duration:.1f}s ({pipeline_duration/60:.1f} min)
End Time: {datetime.now()}

EXECUTION LOG:
""")

for log in execution_log:
    print(log)

print("""
═══════════════════════════════════════════════════════
""")

# COMMAND ----------

# MAGIC %md
# MAGIC  Pipeline Metrics

# COMMAND ----------

print("=== PIPELINE METRICS ===")

spark.sql("""
    SELECT
        'Bronze' as layer,
        (SELECT COUNT(*) FROM main.bronze.orders) as records
    UNION ALL
    SELECT 'Silver', (SELECT COUNT(*) FROM main.silver.orders)
    UNION ALL
    SELECT 'Gold Dimensions', (
        SELECT 
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_customer) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_product) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_date) +
            (SELECT COUNT(*) FROM main.gold_dimensions.dim_location)
    )
    UNION ALL
    SELECT 'Gold Facts', (
        SELECT 
            (SELECT COUNT(*) FROM main.gold_facts.fact_orders) +
            (SELECT COUNT(*) FROM main.gold_facts.fact_order_items)
    )
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  Business KPIs

# COMMAND ----------

print("=== BUSINESS KPIs ===")

spark.sql("""
    SELECT
        total_orders,
        total_customers,
        total_products,
        total_revenue,
        avg_order_value,
        customer_lifetime_value
    FROM main.gold_aggregates.executive_kpi_summary
""").display()

# COMMAND ----------

print("""
═══════════════════════════════════════════════════════
🎉 PIPELINE EXECUTION COMPLETE! 🎉
═══════════════════════════════════════════════════════

NEXT STEPS:
1. Create Databricks SQL dashboards
2. Set up scheduled jobs
3. Configure email alerts
4. Update GitHub repository

═══════════════════════════════════════════════════════
""")
