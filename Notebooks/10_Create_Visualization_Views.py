# Databricks notebook source
# MAGIC %md
# MAGIC 10 - Create Visualization Views for Dashboards
# MAGIC
# MAGIC Creates SQL views optimized for Databricks SQL dashboards

# COMMAND ----------

# MAGIC %md
# MAGIC  1. Executive KPI View

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_executive_kpis AS
    SELECT
        'Total Revenue' as metric_name,
        CONCAT('£', FORMAT_NUMBER(total_revenue, 2)) as metric_value,
        total_revenue as numeric_value,
        1 as sort_order
    FROM main.gold_aggregates.executive_kpi_summary
    
    UNION ALL
    
    SELECT
        'Total Orders',
        FORMAT_NUMBER(total_orders, 0),
        CAST(total_orders AS DOUBLE),
        2
    FROM main.gold_aggregates.executive_kpi_summary
    
    UNION ALL
    
    SELECT
        'Total Customers',
        FORMAT_NUMBER(total_customers, 0),
        CAST(total_customers AS DOUBLE),
        3
    FROM main.gold_aggregates.executive_kpi_summary
    
    UNION ALL
    
    SELECT
        'Avg Order Value',
        CONCAT('£', FORMAT_NUMBER(avg_order_value, 2)),
        avg_order_value,
        4
    FROM main.gold_aggregates.executive_kpi_summary
    
    UNION ALL
    
    SELECT
        'Customer LTV',
        CONCAT('£', FORMAT_NUMBER(customer_lifetime_value, 2)),
        customer_lifetime_value,
        5
    FROM main.gold_aggregates.executive_kpi_summary
    
    ORDER BY sort_order
""")

print(" Executive KPI view created")

# COMMAND ----------

# Preview
spark.sql("SELECT metric_name, metric_value FROM main.gold_aggregates.vw_executive_kpis").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  2. Sales Trend View (Line Chart)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_sales_trends AS
    SELECT
        year_month,
        month_start_date,
        total_orders,
        unique_customers,
        total_revenue,
        avg_order_value,
        revenue_growth_pct,
        CASE
            WHEN revenue_growth_pct > 0 THEN 'Growth'
            WHEN revenue_growth_pct < 0 THEN 'Decline'
            ELSE 'Stable'
        END as trend_direction
    FROM main.gold_aggregates.monthly_sales_trends
    ORDER BY month_start_date
""")

print(" Sales trend view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_sales_trends").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  3. Customer Segment View (Pie/Bar Chart)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_customer_segments AS
    SELECT
        customer_segment,
        COUNT(*) as customer_count,
        ROUND(AVG(monetary_value), 2) as avg_lifetime_value,
        ROUND(AVG(frequency), 1) as avg_orders,
        ROUND(AVG(recency_days), 0) as avg_days_since_order,
        ROUND(SUM(monetary_value), 2) as total_segment_revenue,
        ROUND(SUM(monetary_value) * 100.0 / SUM(SUM(monetary_value)) OVER(), 2) as revenue_pct
    FROM main.gold_aggregates.customer_rfm_analysis
    GROUP BY customer_segment
    ORDER BY total_segment_revenue DESC
""")

print(" Customer segment view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_customer_segments").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  4. Top Products View (Table/Bar Chart)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_top_products AS
    SELECT
        product_name,
        price_category,
        total_revenue,
        total_units_sold,
        times_ordered,
        unique_customers,
        revenue_per_unit,
        product_tier,
        revenue_rank
    FROM main.gold_aggregates.product_performance
    WHERE revenue_rank <= 50
    ORDER BY total_revenue DESC
""")

print(" Top products view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_top_products LIMIT 20").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  5. Geographic Performance View (Map/Bar Chart)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_country_performance AS
    SELECT
        country_name,
        region,
        continent,
        total_customers,
        total_orders,
        total_revenue,
        avg_order_value,
        revenue_per_customer,
        ROUND(total_revenue * 100.0 / SUM(total_revenue) OVER(), 2) as revenue_pct,
        DENSE_RANK() OVER (ORDER BY total_revenue DESC) as revenue_rank
    FROM main.gold_aggregates.country_performance
    ORDER BY total_revenue DESC
""")

print(" Country performance view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_country_performance LIMIT 20").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  6. Daily Performance View (Time Series)

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_daily_performance AS
    SELECT
        order_date,
        orders,
        customers,
        revenue,
        items_sold,
        is_weekend,
        day_name,
        AVG(revenue) OVER (
            ORDER BY order_date 
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) as moving_avg_7day
    FROM main.gold_aggregates.daily_sales_summary
    ORDER BY order_date
""")

print(" Daily performance view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_daily_performance LIMIT 20").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  7. RFM Distribution View

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_rfm_distribution AS
    SELECT
        rfm_score,
        customer_segment,
        COUNT(*) as customer_count,
        ROUND(AVG(monetary_value), 2) as avg_ltv,
        ROUND(AVG(frequency), 1) as avg_frequency,
        ROUND(AVG(recency_days), 0) as avg_recency
    FROM main.gold_aggregates.customer_rfm_analysis
    GROUP BY rfm_score, customer_segment
    ORDER BY rfm_score DESC
""")

print(" RFM distribution view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_rfm_distribution").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  8. Weekend vs Weekday Performance

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_weekend_analysis AS
    SELECT
        CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END as day_type,
        COUNT(DISTINCT order_date) as days_count,
        SUM(orders) as total_orders,
        ROUND(SUM(revenue), 2) as total_revenue,
        ROUND(AVG(revenue), 2) as avg_daily_revenue,
        ROUND(AVG(orders), 1) as avg_daily_orders
    FROM main.gold_aggregates.daily_sales_summary
    GROUP BY CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END
""")

print(" Weekend analysis view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_weekend_analysis").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  9. Product Category Performance

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE VIEW main.gold_aggregates.vw_category_performance AS
    SELECT
        product_category,
        price_category,
        COUNT(DISTINCT product_key) as product_count,
        SUM(total_revenue) as category_revenue,
        SUM(total_units_sold) as units_sold,
        ROUND(AVG(avg_selling_price), 2) as avg_price,
        COUNT(DISTINCT CASE WHEN product_tier = 'Top 50' THEN product_key END) as top_products
    FROM main.gold_aggregates.product_performance
    GROUP BY product_category, price_category
    ORDER BY category_revenue DESC
""")

print(" Category performance view created")

# COMMAND ----------

spark.sql("SELECT * FROM main.gold_aggregates.vw_category_performance").display()

# COMMAND ----------

# MAGIC %md
# MAGIC  10. List All Visualization Views

# COMMAND ----------

views_list = spark.sql("""
    SHOW VIEWS IN main.gold_aggregates LIKE 'vw_*'
""")

print("=== VISUALIZATION VIEWS CREATED ===")
views_list.display()

# COMMAND ----------

# MAGIC %md
# MAGIC  Summary

# COMMAND ----------

print("""
═══════════════════════════════════════════════════════
 VISUALIZATION VIEWS CREATED
═══════════════════════════════════════════════════════

Views Created (9 total):
1. vw_executive_kpis          → KPI cards
2. vw_sales_trends             → Line chart
3. vw_customer_segments        → Pie/bar chart
4. vw_top_products            → Table/bar chart
5. vw_country_performance     → Map/bar chart
6. vw_daily_performance       → Time series
7. vw_rfm_distribution        → Histogram
8. vw_weekend_analysis        → Comparison chart
9. vw_category_performance    → Bar chart

Next Steps:
1. Go to Databricks SQL workspace
2. Create queries using these views
3. Build 3-4 dashboards
4. Take screenshots for portfolio

═══════════════════════════════════════════════════════
""")
