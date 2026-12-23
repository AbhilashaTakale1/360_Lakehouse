from pyspark.sql import functions as F

def clean(spark, bronze_path, silver_path):
    crm = spark.read.format("delta").load(f"{bronze_path}/crm")
    crm = (crm.withColumn("email_norm", F.lower(F.trim("email")))
           .withColumn("phone_norm", F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), r"[^0-9]", ""))
           .filter(F.col("customer_id").isNotNull()).dropDuplicates(["customer_id"]))
    web = spark.read.format("delta").load(f"{bronze_path}/web")
    web = (web.withColumn("email_norm", F.lower(F.trim("email")))
           .withColumn("phone_norm", F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), r"[^0-9]", ""))
           .filter(F.col("event_id").isNotNull()).dropDuplicates(["event_id"]))
    support = spark.read.format("delta").load(f"{bronze_path}/support")
    support = (support.withColumn("email_norm", F.lower(F.trim("email")))
               .withColumn("phone_norm", F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), r"[^0-9]", ""))
               .filter(F.col("ticket_id").isNotNull()).dropDuplicates(["ticket_id"]))
    for name, df in [("crm_customers", crm), ("web_events", web), ("support_tickets", support)]:
        df.write.format("delta").mode("overwrite").save(f"{silver_path}/{name}")
    print("Silver tables created")
