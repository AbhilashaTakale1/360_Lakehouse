
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="web_clickstream",
    comment="Cleaned web clickstream events from the Bronze layer"
)
def web_clickstream():

    return (
        spark.readStream
        .table("customer_analytics.bronze.web_clickstream")

        # Clean identifiers and text fields
        .withColumn("event_id", F.trim(F.col("event_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("session_id", F.trim(F.col("session_id")))
        .withColumn("event_type", F.trim(F.col("event_type")))
        .withColumn("page_url", F.trim(F.col("page_url")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("device_type", F.trim(F.col("device_type")))
        .withColumn("browser", F.trim(F.col("browser")))

        # Standardize empty strings as NULL
        .withColumn(
            "customer_id",
            F.when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                F.lit(None).cast("string")
            ).otherwise(F.col("customer_id"))
        )

        # Convert event timestamp and date
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_timestamp")
        )
        .withColumn(
            "event_date",
            F.to_date("event_date")
        )

        # Remove records without an event ID or timestamp
        .filter(
            F.col("event_id").isNotNull()
            & (F.col("event_id") != "")
            & F.col("event_timestamp").isNotNull()
        )
    )
