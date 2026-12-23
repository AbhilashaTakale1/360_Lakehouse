
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="crm_customers",
    comment="Cleaned CRM customer data from the Bronze layer"
)
def crm_customers():

    return (
        spark.readStream
        .table("customer_analytics.bronze.crm_customers")

        # Clean text columns
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("state", F.trim(F.col("state")))

        # Standardize empty email and phone values as NULL
        .withColumn(
            "email",
            F.when(
                F.col("email").isNull() | (F.col("email") == ""),
                F.lit(None).cast("string")
            ).otherwise(F.col("email"))
        )
        .withColumn(
            "phone",
            F.when(
                F.col("phone").isNull() | (F.trim(F.col("phone")) == ""),
                F.lit(None).cast("string")
            ).otherwise(F.trim(F.col("phone")))
        )

        # Standardize date and timestamp columns
        .withColumn("date_of_birth", F.to_date("date_of_birth"))
        .withColumn("signup_date", F.to_date("signup_date"))
        .withColumn("created_at", F.to_timestamp("created_at"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))

        # Remove records without a valid customer ID
        .filter(
            F.col("customer_id").isNotNull()
            & (F.col("customer_id") != "")
        )
    )
