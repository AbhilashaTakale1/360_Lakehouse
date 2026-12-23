
from pyspark import pipelines as dp


@dp.materialized_view(
    name="fact_clickstream",
    comment="Clickstream fact table with one row per customer activity event"
)
def fact_clickstream():

    clickstream = spark.read.table(
        "customer_analytics.silver.web_clickstream"
    )

    customers = spark.read.table(
        "customer_analytics.gold.dim_customer"
    )

    return (
        clickstream.alias("e")
        .join(
            customers.select("customer_id", "customer_key").alias("c"),
            on="customer_id",
            how="inner"
        )
        .select(
            "event_id",
            "customer_key",
            "customer_id",
            "session_id",
            "event_type",
            "page_url",
            "product_id",
            "device_type",
            "browser",
            "ip_address",
            "referrer",
            "event_timestamp",
            "event_date"
        )
    )

    """
    Why this design?
- event_id identifies each event.
- customer_key connects the event to the customer dimension.
- customer_id retains the original business identifier.
- The remaining columns preserve event-level analytical details.
- The inner join ensures every fact record has a matching customer dimension record.
    """
