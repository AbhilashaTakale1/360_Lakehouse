
from pyspark import pipelines as dp

# Source CSV location
CLICKSTREAM_SOURCE_PATH = "/Volumes/customer_analytics/bronze/source_files/clickstream/"

# Create Bronze Clickstream Streaming Table
@dp.table(
    name="web_clickstream",
    comment="Raw web clickstream events ingested incrementally using Auto Loader"
)
def web_clickstream():

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(CLICKSTREAM_SOURCE_PATH)
    )
