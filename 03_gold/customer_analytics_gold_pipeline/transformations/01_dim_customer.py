
from pyspark import pipelines as dp
from pyspark.sql import functions as F


"""
#Maintain one record per customer, containing the latest customer profile information from Silver.

# /*
# Why are we using xxhash64?
# It generates a consistent numeric key from customer_id. The same customer gets the same key when the pipeline refreshes.

# This avoids generating unstable keys during repeated processing. We'll use this key to connect both fact tables to dim_customer.

# Modelling choice: This is initially a Type 1 dimension—one current profile per customer, without historical versions.
"""
@dp.materialized_view(
    name="dim_customer",
    comment="Customer dimension containing one current profile per customer"
)
def dim_customer():

    return (
        spark.read.table("customer_analytics.silver.crm_customers")

        .filter(
            F.col("customer_id").isNotNull()
            & (F.trim(F.col("customer_id")) != "")
        )

        .select(
            F.xxhash64("customer_id").alias("customer_key"),
            F.col("customer_id"),
            F.col("first_name"),
            F.col("last_name"),
            F.col("email"),
            F.col("phone"),
            F.col("date_of_birth"),
            F.col("gender"),
            F.col("city"),
            F.col("state"),
            F.col("country"),
            F.col("postal_code"),
            F.col("signup_date"),
            F.col("customer_status"),
            F.col("loyalty_tier"),
            F.col("created_at"),
            F.col("updated_at")
        )
    )
