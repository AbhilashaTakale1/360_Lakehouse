
from pyspark import pipelines as dp

# Source CSV location
CRM_SOURCE_PATH = "/Volumes/customer_analytics/bronze/source_files/crm/"

# Create Bronze CRM Streaming Table
@dp.table(
    name="crm_customers",
    comment="Raw CRM customer data ingested incrementally using Auto Loader"
)
def crm_customers():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(CRM_SOURCE_PATH)
    )
