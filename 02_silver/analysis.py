# Databricks notebook source
# MAGIC %md
# MAGIC We should not blindly remove duplicate rows. First, we need to identify whether different CRM records represent the same customer.
# MAGIC
# MAGIC Let's inspect duplicate customer IDs, emails and phone numbers.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT customer_id) AS unique_customer_ids,
# MAGIC     COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_customer_ids,
# MAGIC     COUNT(DISTINCT LOWER(TRIM(email))) AS unique_emails,
# MAGIC     SUM(CASE WHEN email IS NULL OR TRIM(email) = ''
# MAGIC         THEN 1 ELSE 0 END) AS missing_emails,
# MAGIC     SUM(CASE WHEN phone IS NULL OR TRIM(phone) = ''
# MAGIC         THEN 1 ELSE 0 END) AS missing_phones
# MAGIC FROM customer_analytics.silver.crm_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC duplicate emails:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     LOWER(TRIM(email)) AS email,
# MAGIC     COUNT(*) AS record_count,
# MAGIC     COLLECT_SET(customer_id) AS customer_ids
# MAGIC FROM customer_analytics.silver.crm_customers
# MAGIC WHERE email IS NOT NULL AND TRIM(email) != ''
# MAGIC GROUP BY LOWER(TRIM(email))
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY record_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Why this step matters: Two records with different customer IDs but the same email may represent the same person. But missing emails and shared phone numbers need careful handling.

# COMMAND ----------

# MAGIC %md
# MAGIC Check duplicate phone numbers

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     TRIM(phone) AS phone,
# MAGIC     COUNT(*) AS record_count,
# MAGIC     COLLECT_SET(customer_id) AS customer_ids
# MAGIC FROM customer_analytics.silver.crm_customers
# MAGIC WHERE phone IS NOT NULL
# MAGIC   AND TRIM(phone) != ''
# MAGIC GROUP BY TRIM(phone)
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY record_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC — Check cross-source customer matching: Now we'll check whether all clickstream events and support tickets refer to customers that exist in CRM.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'clickstream' AS source,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT w.customer_id) AS matched_customers,
# MAGIC     SUM(CASE WHEN c.customer_id IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS unmatched_records
# MAGIC FROM customer_analytics.silver.web_clickstream w
# MAGIC LEFT JOIN customer_analytics.silver.crm_customers c
# MAGIC     ON w.customer_id = c.customer_id
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'support_tickets',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT s.customer_id),
# MAGIC     SUM(CASE WHEN c.customer_id IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM customer_analytics.silver.support_tickets s
# MAGIC LEFT JOIN customer_analytics.silver.crm_customers c
# MAGIC     ON s.customer_id = c.customer_id;

# COMMAND ----------

# MAGIC %md
# MAGIC Check whether Silver data contains duplicate event and ticket IDs
# MAGIC Before building Gold, we should validate the uniqueness of source record identifiers.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'clickstream' AS source,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT event_id) AS unique_ids,
# MAGIC     COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_ids
# MAGIC FROM customer_analytics.silver.web_clickstream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'support_tickets',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT ticket_id),
# MAGIC     COUNT(*) - COUNT(DISTINCT ticket_id)
# MAGIC FROM customer_analytics.silver.support_tickets;

# COMMAND ----------

# MAGIC %md
# MAGIC We will aggregate clickstream and support data separately by customer_id before joining them to CRM. Otherwise, joining raw events and tickets directly can multiply rows and produce incorrect counts.

# COMMAND ----------

