
from pyspark import pipelines as dp


@dp.materialized_view(
    name="fact_support_tickets",
    comment="Support ticket fact table with one row per customer support ticket"
)
def fact_support_tickets():

    # Read cleaned support ticket records from the Silver layer.
    tickets = spark.read.table(
        "customer_analytics.silver.support_tickets"
    )

    # Read the customer dimension to obtain the surrogate customer key.
    customers = spark.read.table(
        "customer_analytics.gold.dim_customer"
    )

    # Connect each ticket to its corresponding customer.
    # An inner join ensures every fact record has a valid customer_key.
    return (
        tickets.alias("t")
        .join(
            customers.select("customer_id", "customer_key").alias("c"),
            on="customer_id",
            how="inner"
        )

        # Keep the original ticket details and add the customer surrogate key.
        # Each output row represents one support ticket.
        .select(
            "ticket_id",
            "customer_key",
            "customer_id",
            "ticket_subject",
            "ticket_description",
            "category",
            "priority",
            "status",
            "channel",
            "assigned_agent",
            "created_at",
            "updated_at",
            "resolved_at",
            "resolution_hours",
            "customer_rating"
        )
    )




"""
What we're achieving:
- ticket_id identifies each support ticket.
- customer_key connects the ticket to dim_customer.
- Ticket details help analysts study support categories, priorities and resolution times.
- We preserve ticket-level detail instead of aggregating tickets prematurely.

"""