# Databricks notebook source
# MAGIC %md
# MAGIC Implements comprehensive data quality checks

# COMMAND ----------

from pyspark.sql.functions import col, count, when, sum, avg, stddev, min, max, current_timestamp, lit

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC  Referential Integrity Checks

# COMMAND ----------

ref_integrity = spark.sql("""
    SELECT
        'Orders without Customers' as check_name,
        COUNT(*) as violation_count
    FROM main.silver.orders o
    LEFT JOIN main.silver.customers c ON o.customer_id = c.customer_id
    WHERE c.customer_id IS NULL
    
    UNION ALL
    
    SELECT
        'Order Items without Orders',
        COUNT(*)
    FROM main.silver.order_items oi
    LEFT JOIN main.silver.orders o ON oi.order_id = o.order_id
    WHERE o.order_id IS NULL
    
    UNION ALL
    
    SELECT
        'Order Items without Products',
        COUNT(*)
    FROM main.silver.order_items oi
    LEFT JOIN main.silver.products p ON oi.product_id = p.product_id
    WHERE p.product_id IS NULL
    
    UNION ALL
    
    SELECT
        'Facts without Customers',
        COUNT(*)
    FROM main.gold_facts.fact_orders f
    LEFT JOIN main.gold_dimensions.dim_customer c ON f.customer_key = c.customer_key
    WHERE c.customer_key IS NULL
    
    UNION ALL
    
    SELECT
        'Facts without Dates',
        COUNT(*)
    FROM main.gold_facts.fact_orders f
    LEFT JOIN main.gold_dimensions.dim_date d ON f.date_key = d.date_key
    WHERE d.date_key IS NULL
""")

ref_integrity.display()

# COMMAND ----------

# MAGIC %md
# MAGIC 2. Business Rule Validation

# COMMAND ----------

business_rules = spark.sql("""
    SELECT
        'Orders with Zero/Negative Total' as rule_name,
        COUNT(*) as violation_count,
        'Silver Orders' as table_name
    FROM main.silver.orders
    WHERE total_amount <= 0
    
    UNION ALL
    
    SELECT
        'Orders with Zero Line Items',
        COUNT(*),
        'Silver Orders'
    FROM main.silver.orders
    WHERE line_item_count = 0
    
    UNION ALL
    
    SELECT
        'Products with Zero/Negative Price',
        COUNT(*),
        'Silver Products'
    FROM main.silver.products
    WHERE product_price <= 0
    
    UNION ALL
    
    SELECT
        'Order Items with Zero/Negative Quantity',
        COUNT(*),
        'Silver Order Items'
    FROM main.silver.order_items
    WHERE quantity <= 0
    
    UNION ALL
    
    SELECT
        'Future Order Dates',
        COUNT(*),
        'Silver Orders'
    FROM main.silver.orders
    WHERE order_date > CURRENT_DATE()
    
    UNION ALL
    
    SELECT
        'Null Customer IDs',
        COUNT(*),
        'Silver Orders'
    FROM main.silver.orders
    WHERE customer_id IS NULL
""")

business_rules.display()

# COMMAND ----------

# MAGIC %md
# MAGIC 3. Data Completeness Check

# COMMAND ----------

completeness = spark.sql("""
    SELECT
        'main.silver.orders' as table_name,
        'customer_id' as column_name,
        COUNT(*) as total_rows,
        COUNT(customer_id) as non_null_rows,
        COUNT(*) - COUNT(customer_id) as null_rows,
        ROUND((COUNT(customer_id) * 100.0 / COUNT(*)), 2) as completeness_pct
    FROM main.silver.orders
    
    UNION ALL
    
    SELECT
        'main.silver.orders',
        'total_amount',
        COUNT(*),
        COUNT(total_amount),
        COUNT(*) - COUNT(total_amount),
        ROUND((COUNT(total_amount) * 100.0 / COUNT(*)), 2)
    FROM main.silver.orders
    
    UNION ALL
    
    SELECT
        'main.silver.customers',
        'country',
        COUNT(*),
        COUNT(country),
        COUNT(*) - COUNT(country),
        ROUND((COUNT(country) * 100.0 / COUNT(*)), 2)
    FROM main.silver.customers
    
    UNION ALL
    
    SELECT
        'main.silver.products',
        'product_name',
        COUNT(*),
        COUNT(product_name),
        COUNT(*) - COUNT(product_name),
        ROUND((COUNT(product_name) * 100.0 / COUNT(*)), 2)
    FROM main.silver.products
""")

completeness.display()

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Anomaly Detection - Statistical Outliers

# COMMAND ----------

print("ANOMALY DETECTION: HIGH VALUE ORDERS")

anomaly_orders = spark.sql("""
    WITH order_stats AS (
        SELECT
            AVG(total_amount) as avg_amount,
            STDDEV(total_amount) as stddev_amount
        FROM main.silver.orders
    )
    SELECT
        o.order_id,
        o.customer_id,
        o.order_date,
        o.total_amount,
        o.line_item_count,
        ROUND((o.total_amount - s.avg_amount) / s.stddev_amount, 2) as z_score
    FROM main.silver.orders o
    CROSS JOIN order_stats s
    WHERE ABS((o.total_amount - s.avg_amount) / s.stddev_amount) > 3
    ORDER BY z_score DESC
""")

anomaly_count = anomaly_orders.count()
print(f"Orders with Z-score > 3: {anomaly_count}")

if anomaly_count > 0:
    anomaly_orders.limit(10).display()

# COMMAND ----------

print("ANOMALY DETECTION: PRODUCT PRICING")

price_anomalies = spark.sql("""
    WITH price_stats AS (
        SELECT
            AVG(product_price) as avg_price,
            STDDEV(product_price) as stddev_price
        FROM main.silver.products
    )
    SELECT
        p.product_id,
        p.product_name,
        p.product_price,
        p.price_category,
        ROUND((p.product_price - s.avg_price) / s.stddev_price, 2) as z_score
    FROM main.silver.products p
    CROSS JOIN price_stats s
    WHERE ABS((p.product_price - s.avg_price) / s.stddev_price) > 3
    ORDER BY z_score DESC
""")

price_anomaly_count = price_anomalies.count()
print(f"Products with price Z-score > 3: {price_anomaly_count}")

if price_anomaly_count > 0:
    price_anomalies.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC  5. Data Freshness Check

# COMMAND ----------

freshness = spark.sql("""
    SELECT
        'Bronze Orders' as layer_table,
        MAX(ingestion_timestamp) as last_ingestion,
        DATEDIFF(CURRENT_TIMESTAMP(), MAX(ingestion_timestamp)) as days_since_ingestion
    FROM main.bronze.orders
    
    UNION ALL
    
    SELECT
        'Silver Orders',
        MAX(silver_processed_timestamp),
        DATEDIFF(CURRENT_TIMESTAMP(), MAX(silver_processed_timestamp))
    FROM main.silver.orders
    
    UNION ALL
    
    SELECT
        'Silver Customers',
        MAX(silver_processed_timestamp),
        DATEDIFF(CURRENT_TIMESTAMP(), MAX(silver_processed_timestamp))
    FROM main.silver.customers
    
    UNION ALL
    
    SELECT
        'Silver Products',
        MAX(silver_processing_timestamp),
        DATEDIFF(CURRENT_TIMESTAMP(), MAX(silver_processing_timestamp))
    FROM main.silver.products
""")

freshness.display()

# COMMAND ----------

# MAGIC %md
# MAGIC 6. Create Quality Checks Summary

# COMMAND ----------

print("CREATING QUALITY CHECKS SUMMARY")

df_quality_checks = spark.sql("""
    SELECT
        CURRENT_TIMESTAMP() as check_timestamp,
        'Referential Integrity' as check_category,
        check_name,
        violation_count,
        CASE 
            WHEN violation_count = 0 THEN 'PASS'
            ELSE 'FAIL'
        END as status
    FROM (
        SELECT
            'Orders without Customers' as check_name,
            COUNT(*) as violation_count
        FROM main.silver.orders o
        LEFT JOIN main.silver.customers c ON o.customer_id = c.customer_id
        WHERE c.customer_id IS NULL
        
        UNION ALL
        
        SELECT
            'Order Items without Products',
            COUNT(*)
        FROM main.silver.order_items oi
        LEFT JOIN main.silver.products p ON oi.product_id = p.product_id
        WHERE p.product_id IS NULL
        
        UNION ALL
        
        SELECT
            'Facts without Dimensions',
            COUNT(*)
        FROM main.gold_facts.fact_orders f
        LEFT JOIN main.gold_dimensions.dim_customer c ON f.customer_key = c.customer_key
        WHERE c.customer_key IS NULL
    )
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'Business Rules',
        rule_name,
        violation_count,
        CASE 
            WHEN violation_count = 0 THEN 'PASS'
            ELSE 'FAIL'
        END
    FROM (
        SELECT
            'Orders with Zero/Negative Total' as rule_name,
            COUNT(*) as violation_count
        FROM main.silver.orders
        WHERE total_amount <= 0
        
        UNION ALL
        
        SELECT
            'Products with Zero/Negative Price',
            COUNT(*)
        FROM main.silver.products
        WHERE product_price <= 0
        
        UNION ALL
        
        SELECT
            'Order Items with Zero Quantity',
            COUNT(*)
        FROM main.silver.order_items
        WHERE quantity <= 0
    )
""")

df_quality_checks.display()

# COMMAND ----------

# Write to monitoring table
df_quality_checks.write.format("delta")\
    .mode("append")\
    .saveAsTable("main.monitoring.quality_checks")

print("Quality checks saved to main.monitoring.quality_checks")

# COMMAND ----------

# MAGIC %md
# MAGIC  7. Row Count Monitoring

# COMMAND ----------

print(" ROW COUNT MONITORING ")

df_row_counts = spark.sql("""
    SELECT
        CURRENT_TIMESTAMP() as snapshot_timestamp,
        'main.bronze.orders' as table_name,
        'Bronze' as layer,
        COUNT(*) as row_count
    FROM main.bronze.orders
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.silver.orders',
        'Silver',
        COUNT(*)
    FROM main.silver.orders
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.silver.customers',
        'Silver',
        COUNT(*)
    FROM main.silver.customers
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.silver.products',
        'Silver',
        COUNT(*)
    FROM main.silver.products
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.gold_dimensions.dim_customer',
        'Gold',
        COUNT(*)
    FROM main.gold_dimensions.dim_customer
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.gold_facts.fact_orders',
        'Gold',
        COUNT(*)
    FROM main.gold_facts.fact_orders
    
    UNION ALL
    
    SELECT
        CURRENT_TIMESTAMP(),
        'main.gold_aggregates.customer_rfm_analysis',
        'Gold',
        COUNT(*)
    FROM main.gold_aggregates.customer_rfm_analysis
""")

df_row_counts.display()

# COMMAND ----------

# Write to monitoring table
df_row_counts.write.format("delta")\
    .mode("append")\
    .saveAsTable("main.monitoring.row_count_history")

print(" Row counts saved to main.monitoring.row_count_history")

# COMMAND ----------

# MAGIC %md
# MAGIC  8. Quality Score Summary

# COMMAND ----------

print(" QUALITY SCORE SUMMARY ")

quality_score = spark.sql("""
    SELECT
        check_category,
        COUNT(*) as total_checks,
        SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) as passed_checks,
        SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) as failed_checks,
        ROUND(SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as quality_score_pct
    FROM main.monitoring.quality_checks
    WHERE DATE(check_timestamp) = CURRENT_DATE()
    GROUP BY check_category
""")

quality_score.display()

# COMMAND ----------

# MAGIC %md
# MAGIC  9. Create Quality Dashboard View

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.monitoring.quality_dashboard AS
    SELECT
        DATE(check_timestamp) as check_date,
        check_category,
        check_name,
        violation_count,
        status,
        CASE
            WHEN violation_count = 0 THEN ' Pass'
            WHEN violation_count < 10 THEN '⚠ Warning'
            ELSE '✗ Fail'
        END as visual_status
    FROM main.monitoring.quality_checks
    ORDER BY check_timestamp DESC, check_category, check_name
""")

print(" Quality dashboard view created!")

# COMMAND ----------

# View the dashboard
spark.sql("SELECT * FROM main.monitoring.quality_dashboard LIMIT 20").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  10. Data Profiling Example

# COMMAND ----------

print(" DATA PROFILING: ORDERS ")

orders_profile = spark.sql("""
    SELECT
        'total_amount' as metric,
        ROUND(MIN(total_amount), 2) as min_value,
        ROUND(MAX(total_amount), 2) as max_value,
        ROUND(AVG(total_amount), 2) as avg_value,
        ROUND(STDDEV(total_amount), 2) as stddev_value,
        ROUND(PERCENTILE(total_amount, 0.5), 2) as median_value
    FROM main.silver.orders
    
    UNION ALL
    
    SELECT
        'line_item_count',
        MIN(line_item_count),
        MAX(line_item_count),
        ROUND(AVG(line_item_count), 2),
        ROUND(STDDEV(line_item_count), 2),
        PERCENTILE(line_item_count, 0.5)
    FROM main.silver.orders
""")

orders_profile.display()

# COMMAND ----------

# MAGIC %md
# MAGIC  Summary

# COMMAND ----------

print("""
═══════════════════════════════════════════════════════
 DATA QUALITY MONITORING COMPLETE
═══════════════════════════════════════════════════════

Checks Performed:
 Referential integrity across all layers
 Business rule validation
 Data completeness analysis
 Statistical anomaly detection
 Data freshness monitoring
 Row count tracking

Tables Created:
 main.monitoring.quality_checks
 main.monitoring.row_count_history
 main.monitoring.quality_dashboard (view)

Quality Score:
Check main.monitoring.quality_dashboard for overall score
═══════════════════════════════════════════════════════
""")
