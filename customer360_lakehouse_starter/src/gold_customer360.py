from pyspark.sql import functions as F

def build(spark, silver_path, gold_path):
    customers = spark.read.format("delta").load(f"{silver_path}/customer_master")
    identity = spark.read.format("delta").load(f"{silver_path}/identity_crosswalk")
    web = spark.read.format("delta").load(f"{silver_path}/web_events")
    tickets = spark.read.format("delta").load(f"{silver_path}/support_tickets")

    def attach(df, id_col):
        return (df.alias("x").join(identity.select("golden_customer_id","email_norm","phone_norm").alias("i"),
            ((F.col("x.email_norm") == F.col("i.email_norm")) & (F.col("x.email_norm") != "")) |
            (((F.col("x.email_norm").isNull()) | (F.col("x.email_norm") == "")) &
             (F.col("x.phone_norm") != "") & (F.col("x.phone_norm") == F.col("i.phone_norm"))),
            "left").select(F.col(f"x.{id_col}").alias(id_col), F.col("i.golden_customer_id")))

    web_ids = attach(web, "event_id")
    ticket_ids = attach(tickets, "ticket_id")
    wm = web_ids.groupBy("golden_customer_id").agg(F.count("event_id").alias("web_events"))
    tm = (ticket_ids.join(tickets.select("ticket_id","status"), "ticket_id")
          .groupBy("golden_customer_id")
          .agg(F.count("ticket_id").alias("support_tickets"),
               F.sum(F.when(F.lower("status") == "open", 1).otherwise(0)).alias("open_tickets")))
    result = (customers.select("golden_customer_id","customer_id","name","email","phone","city")
              .join(wm, "golden_customer_id", "left").join(tm, "golden_customer_id", "left")
              .fillna({"web_events":0,"support_tickets":0,"open_tickets":0})
              .withColumn("gold_updated_at", F.current_timestamp()))
    result.write.format("delta").mode("overwrite").save(f"{gold_path}/customer360")
    result.orderBy("name").show(truncate=False)
