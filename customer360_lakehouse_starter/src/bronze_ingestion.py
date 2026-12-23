from pyspark.sql import functions as F

def load_csv(spark, project_root, source, filename, bronze_path):
    df = (spark.read.option("header", True).option("inferSchema", True)
          .csv(str(project_root / "data" / filename))
          .withColumn("_source_system", F.lit(source))
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name()))
    (df.write.format("delta").mode("overwrite").save(f"{bronze_path}/{source}"))
    print(f"Bronze {source}: {df.count()} rows")

def run_bronze(spark, project_root, bronze_path):
    for source in ["crm", "web", "support"]:
        load_csv(spark, project_root, source, f"{source}.csv", bronze_path)
