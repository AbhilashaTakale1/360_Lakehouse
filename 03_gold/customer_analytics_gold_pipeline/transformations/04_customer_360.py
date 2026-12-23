"""An important modelling rule: we'll aggregate each fact table separately before joining them. Otherwise, joining raw clickstream events with raw tickets could multiply rows and produce incorrect counts."""



from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="customer_360",
    comment="Unified customer view combining profile, website activity and support metrics"
)
def customer_360():

    # --------------------------------------------------
    # 1. Read the customer dimension and both fact tables
    # --------------------------------------------------

    customers = spark.read.table(
        "customer_analytics.gold.dim_customer"
    )

    clickstream = spark.read.table(
        "customer_analytics.gold.fact_clickstream"
    )

    tickets = spark.read.table(
        "customer_analytics.gold.fact_support_tickets"
    )

    # --------------------------------------------------
    # 2. Aggregate clickstream data at customer level
    # --------------------------------------------------
    # Each customer gets one summary row, regardless of
    # how many individual website events they generated.

    clickstream_metrics = (
        clickstream
        .groupBy("customer_key")
        .agg(
            F.count("event_id").alias("total_events"),

            # Count unique website sessions per customer.
            F.countDistinct("session_id").alias("total_sessions"),

            # Find the most recent website activity.
            F.max("event_timestamp").alias("last_activity_timestamp")
        )
    )

    # --------------------------------------------------
    # 3. Aggregate support tickets at customer level
    # --------------------------------------------------
    # Each customer gets one support summary row.

    support_metrics = (
        tickets
        .groupBy("customer_key")
        .agg(
            # Total number of tickets raised.
            F.count("ticket_id").alias("total_tickets"),

            # Count tickets whose status is currently Open.
            # lower() makes the comparison case-insensitive.
            F.sum(
                F.when(
                    F.lower(F.trim(F.col("status"))) == "open",
                    1
                ).otherwise(0)
            ).alias("open_tickets"),

            # Average resolution time, ignoring NULL values.
            F.avg("resolution_hours").alias("avg_resolution_hours"),

            # Average customer satisfaction rating.
            F.avg("customer_rating").alias("avg_customer_rating")
        )
    )

    # --------------------------------------------------
    # 4. Combine customer profile and aggregated metrics
    # --------------------------------------------------

    result = (
        customers.alias("c")

        # LEFT JOIN keeps customers even if they have
        # no recorded website activity.
        .join(
            clickstream_metrics.alias("w"),
            on="customer_key",
            how="left"
        )

        # LEFT JOIN also keeps customers with no support tickets.
        .join(
            support_metrics.alias("s"),
            on="customer_key",
            how="left"
        )

        # --------------------------------------------------
        # 5. Select final Customer 360 columns
        # --------------------------------------------------
        .select(
            "c.*",

            # Website activity metrics.
            F.coalesce(
                F.col("w.total_events"), F.lit(0)
            ).alias("total_events"),

            F.coalesce(
                F.col("w.total_sessions"), F.lit(0)
            ).alias("total_sessions"),

            F.col("w.last_activity_timestamp"),

            # Support metrics.
            F.coalesce(
                F.col("s.total_tickets"), F.lit(0)
            ).alias("total_tickets"),

            F.coalesce(
                F.col("s.open_tickets"), F.lit(0)
            ).alias("open_tickets"),

            F.col("s.avg_resolution_hours"),
            F.col("s.avg_customer_rating")
        )
    )

    return result



"""What the final table will contain
Area	Columns
Customer profile	Name, email, phone, city, loyalty tier, etc.
Website activity	total_events, total_sessions, last_activity_timestamp
Support	total_tickets, open_tickets
Support performance	avg_resolution_hours, avg_customer_rating"""


