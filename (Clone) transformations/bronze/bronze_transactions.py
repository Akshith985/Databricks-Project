from pyspark import pipelines as dp

# Bronze layer: raw, append-only copy of the weekly transaction tables in
# dataengineering.endtoend. Each source table gets its own append flow; rows
# appended to a source later are picked up automatically on later updates.

dp.create_streaming_table(
    name="bronze_transactions",
    comment="Raw transactions ingested from the weekly dataengineering.endtoend source tables",
)


@dp.append_flow(target="bronze_transactions", name="ingest_transactions_2025_01_06")
def ingest_transactions_2025_01_06():
    return spark.readStream.table("dataengineering.endtoend.transactions_2025_01_06")


@dp.append_flow(target="bronze_transactions", name="ingest_transactions_2025_01_13")
def ingest_transactions_2025_01_13():
    return spark.readStream.table("dataengineering.endtoend.transactions_2025_01_13")


@dp.append_flow(target="bronze_transactions", name="ingest_transactions_2025_01_20")
def ingest_transactions_2025_01_20():
    return spark.readStream.table("dataengineering.endtoend.transactions_2025_01_20")


@dp.append_flow(target="bronze_transactions", name="ingest_transactions_2025_01_27")
def ingest_transactions_2025_01_27():
    return spark.readStream.table("dataengineering.endtoend.transactions_2025_01_27")
