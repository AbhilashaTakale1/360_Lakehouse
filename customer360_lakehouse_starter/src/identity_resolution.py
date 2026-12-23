from pyspark.sql import functions as F

def resolve(spark, silver_path):
    crm = spark.read.format("delta").load(f"{silver_path}/crm_customers")
    crm = crm.withColumn("identity_key",
        F.when(F.col("email_norm").isNotNull() & (F.col("email_norm") != ""),
               F.concat(F.lit("email:"), F.col("email_norm")))
         .when(F.col("phone_norm") != "", F.concat(F.lit("phone:"), F.col("phone_norm"))))
    crm = crm.filter(F.col("identity_key").isNotNull())
    crosswalk = crm.select("customer_id", "identity_key", "email_norm", "phone_norm").withColumn(
        "golden_customer_id",
        F.sha2(F.concat_ws("::", F.lit("customer360-v1"), F.col("identity_key")), 256))
    crosswalk.write.format("delta").mode("overwrite").save(f"{silver_path}/identity_crosswalk")
    master = (crm.withColumn("golden_customer_id",
        F.sha2(F.concat_ws("::", F.lit("customer360-v1"), F.col("identity_key")), 256))
        .dropDuplicates(["golden_customer_id"]))
    master.write.format("delta").mode("overwrite").save(f"{silver_path}/customer_master")
    print("Identity crosswalk and customer master created")
