from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Silver layer: cleaned transactions.
#   - normalize product names: trim, collapse repeated spaces, title-case
#     (e.g. "  PHONE CHARGER " -> "Phone Charger", "yOGA mAT" -> "Yoga Mat")
#   - trim category / store_location / payment_method
#   - drop the ingestion helper column _rescued_data
#   - deduplicate on transaction_id within the watermark window
#   - drop rows failing key-field or amount validation


@dp.table(
    name="silver_transactions",
    comment="Cleaned, deduplicated and validated transactions",
)
@dp.expect_all_or_drop(
    {
        "valid_transaction_id": "transaction_id IS NOT NULL",
        "valid_customer_id": "customer_id IS NOT NULL AND customer_id != ''",
        "valid_product_id": "product_id IS NOT NULL",
        "valid_transaction_date": "transaction_date IS NOT NULL",
        "valid_quantity": "quantity > 0",
        "valid_unit_price": "unit_price > 0",
        "valid_total_amount": "total_amount > 0",
    }
)
@dp.expect(
    "consistent_total_amount",
    "abs(total_amount - quantity * unit_price) <= 0.01",
)
def silver_transactions():
    return (
        spark.readStream.table("bronze_transactions")
        .withColumn(
            "product_name",
            F.initcap(F.regexp_replace(F.trim(F.col("product_name")), "\\s+", " ")),
        )
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("store_location", F.trim(F.col("store_location")))
        .withColumn("payment_method", F.trim(F.col("payment_method")))
        .drop("_rescued_data")
        .withWatermark("transaction_date", "7 days")
        .dropDuplicatesWithinWatermark(["transaction_id"])
    )
