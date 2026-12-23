
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="support_tickets",
    comment="Cleaned support ticket data from the Bronze layer"
)
def support_tickets():

    return (
        spark.readStream
        .table("customer_analytics.bronze.support_tickets")

        # Clean identifiers and text fields
        .withColumn("ticket_id", F.trim(F.col("ticket_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("ticket_subject", F.trim(F.col("ticket_subject")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("priority", F.trim(F.col("priority")))
        .withColumn("status", F.trim(F.col("status")))
        .withColumn("channel", F.trim(F.col("channel")))
        .withColumn("assigned_agent", F.trim(F.col("assigned_agent")))

        # Standardize empty customer IDs as NULL
        .withColumn(
            "customer_id",
            F.when(
                F.col("customer_id").isNull() | (F.col("customer_id") == ""),
                F.lit(None).cast("string")
            ).otherwise(F.col("customer_id"))
        )

        # Convert date and timestamp columns
        .withColumn("created_at", F.to_timestamp("created_at"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("resolved_at", F.to_timestamp("resolved_at"))

        # Remove records without a ticket ID or creation timestamp
        .filter(
            F.col("ticket_id").isNotNull()
            & (F.col("ticket_id") != "")
            & F.col("created_at").isNotNull()
        )
    )
