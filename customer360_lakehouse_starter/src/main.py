from pathlib import Path
from spark_session import get_spark
from bronze_ingestion import run_bronze
from silver_transform import clean
from identity_resolution import resolve
from gold_customer360 import build

def main():
    root = Path(__file__).resolve().parents[1]
    base = root / "lakehouse"
    spark = get_spark()
    try:
        run_bronze(spark, root, str(base / "bronze"))
        clean(spark, str(base / "bronze"), str(base / "silver"))
        resolve(spark, str(base / "silver"))
        build(spark, str(base / "silver"), str(base / "gold"))
        print("Customer 360 pipeline completed.")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
