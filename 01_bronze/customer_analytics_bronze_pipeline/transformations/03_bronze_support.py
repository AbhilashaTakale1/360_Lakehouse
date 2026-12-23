
from pyspark import pipelines as dp

# Source CSV location
SUPPORT_SOURCE_PATH = "/Volumes/customer_analytics/bronze/source_files/support/"

# Create Bronze Support Streaming Table
@dp.table(
    name="support_tickets",
    comment="Raw customer support tickets ingested incrementally using Auto Loader"
)
def support_tickets():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(SUPPORT_SOURCE_PATH)
    )
