from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold layer: one row per calendar day tracking daily transaction activity.
# Reads silver in batch mode, so the aggregates refresh as silver changes.


@dp.materialized_view(
    name="gold_daily_transactions",
    comment="Daily transaction metrics: count, revenue, items sold, unique customers, average order value",
    cluster_by=["transaction_date"],
)
def gold_daily_transactions():
    silver = spark.read.table("silver_transactions")
    return silver.groupBy(
        F.to_date("transaction_date").alias("transaction_date")
    ).agg(
        F.count("*").alias("transaction_count"),
        F.sum(F.col("total_amount").cast("DECIMAL(10,2)")).alias("total_revenue"),
        F.sum("quantity").alias("total_items_sold"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.round(F.avg(F.col("total_amount").cast("DECIMAL(10,2)")), 2).alias(
            "avg_transaction_value"
        ),
    )
