
from pyspark.sql import functions as F
from datetime import datetime



CATALOG = "customer_analytics"

# Store quality results in a separate Unity Catalog schema.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.data_quality")

# List to collect the results of all quality checks.
quality_results = []



def record_result(table_name, check_name, failed_records, details):

    # If no records failed, the check passes.
    status = "PASS" if failed_records == 0 else "FAIL"

    quality_results.append({
        "table_name": table_name,
        "check_name": check_name,
        "status": status,
        "failed_records": int(failed_records),
        "details": details,
        "checked_at": datetime.utcnow()
    })



def check_not_empty(table_name, df):

    total_records = df.count()

    # An empty table indicates an ingestion or processing issue.
    failed_records = 0 if total_records > 0 else 1

    record_result(
        table_name,
        "TABLE_NOT_EMPTY",
        failed_records,
        f"Total records: {total_records}"
    )



def check_null_primary_key(table_name, df, primary_key):

    # Count records where the primary key is NULL or blank.
    failed_records = df.filter(
        F.col(primary_key).isNull() |
        (F.trim(F.col(primary_key)) == "")
    ).count()

    record_result(
        table_name,
        "PRIMARY_KEY_NOT_NULL",
        failed_records,
        f"Column checked: {primary_key}"
    )


def check_duplicate_primary_key(table_name, df, primary_key):

    # Find primary-key values appearing more than once.
    duplicate_groups = (
        df.groupBy(primary_key)
          .count()
          .filter(F.col("count") > 1)
    )

    # Count duplicate groups, not the total duplicated rows.
    failed_records = duplicate_groups.count()

    record_result(
        table_name,
        "PRIMARY_KEY_UNIQUE",
        failed_records,
        f"Duplicate key groups in: {primary_key}"
    )



def check_email_format(table_name, df):

    # Only non-null, non-blank email values are checked.
    # Missing emails are not treated as invalid by this rule.
    invalid_emails = df.filter(
        F.col("email").isNotNull() &
        (F.trim(F.col("email")) != "") &
        (~F.trim(F.col("email")).rlike(
            r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
        ))
    )

    failed_records = invalid_emails.count()

    record_result(
        table_name,
        "EMAIL_FORMAT_VALID",
        failed_records,
        "Checks the format of available email addresses"
    )



crm = spark.table(f"{CATALOG}.silver.crm_customers")

clickstream = spark.table(
    f"{CATALOG}.silver.web_clickstream"
)

support = spark.table(
    f"{CATALOG}.silver.support_tickets"
)


# CRM checks
check_not_empty("crm_customers", crm)
check_null_primary_key("crm_customers", crm, "customer_id")
check_duplicate_primary_key("crm_customers", crm, "customer_id")
check_email_format("crm_customers", crm)

# Clickstream checks
check_not_empty("web_clickstream", clickstream)
check_null_primary_key("web_clickstream", clickstream, "event_id")
check_duplicate_primary_key("web_clickstream", clickstream, "event_id")

# Support ticket checks
check_not_empty("support_tickets", support)
check_null_primary_key("support_tickets", support, "ticket_id")
check_duplicate_primary_key("support_tickets", support, "ticket_id")



# Get the valid customer IDs from CRM.
valid_customer_ids = (
    crm.select("customer_id")
       .filter(F.col("customer_id").isNotNull())
       .distinct()
)

# Find clickstream records whose customer ID does not exist in CRM.
invalid_clickstream = (
    clickstream
    .filter(F.col("customer_id").isNotNull())
    .join(valid_customer_ids, "customer_id", "left_anti")
)

record_result(
    "web_clickstream",
    "CUSTOMER_REFERENCE_VALID",
    invalid_clickstream.count(),
    "Customer IDs should exist in CRM"
)

# Find support tickets whose customer ID does not exist in CRM.
invalid_support = (
    support
    .filter(F.col("customer_id").isNotNull())
    .join(valid_customer_ids, "customer_id", "left_anti")
)

record_result(
    "support_tickets",
    "CUSTOMER_REFERENCE_VALID",
    invalid_support.count(),
    "Customer IDs should exist in CRM"
)




results_df = spark.createDataFrame(quality_results)

# Append results so that each execution creates a new audit record.
(
    results_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{CATALOG}.data_quality.dq_results")
)




display(
    results_df.orderBy("table_name", "check_name")
)

# Print an overall summary.
results_df.groupBy("status").count().show()

print("Data quality checks completed successfully.")



