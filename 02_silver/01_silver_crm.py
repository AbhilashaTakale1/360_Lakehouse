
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

        # Clean text fields
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("city", F.trim(F.col("city")))

        # Convert date and timestamp columns
        .withColumn("date_of_birth", F.to_date("date_of_birth"))
        .withColumn("signup_date", F.to_date("signup_date"))
        .withColumn("created_at", F.to_timestamp("created_at"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))

        # Handle empty email and phone values
        .withColumn(
            "email",
            F.when(F.col("email") == "", None).otherwise(F.col("email"))
        )
        .withColumn(
            "phone",
            F.when(F.trim(F.col("phone")) == "", None)
             .otherwise(F.trim(F.col("phone")))
        )

        # Remove records without a customer ID
        .filter(
            F.col("customer_id").isNotNull()
            & (F.trim(F.col("customer_id")) != "")
        )
    )
