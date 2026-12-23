# Databricks notebook source
# MAGIC %md
# MAGIC 1. Customer KPIs
# MAGIC KPI 1 – Total Customers
# MAGIC SQL calculation: COUNT(DISTINCT customer_id)
# MAGIC - Counts unique customer IDs in the customer dimension.
# MAGIC - DISTINCT prevents the same customer from being counted more than once.
# MAGIC ## "This KPI tells us how many unique customers are registered in our CRM system."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Total Customers
# MAGIC -- Purpose: Count the total number of unique customers
# MAGIC -- Source: Gold Customer Dimension
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers
# MAGIC FROM customer_analytics.gold.dim_customer;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 2 – Customers by Loyalty Tier
# MAGIC SQL calculation: GROUP BY loyalty_tier and COUNT(DISTINCT customer_id)
# MAGIC - Groups customers according to their loyalty tier, such as Gold, Silver, or Bronze.
# MAGIC - Counts the unique customers in each group.
# MAGIC - Missing loyalty tiers are displayed as Unknown.
# MAGIC ## "This shows how our customers are distributed across different loyalty programs."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Customer Distribution by Loyalty Tier
# MAGIC -- Purpose: Understand how customers are distributed across loyalty tiers
# MAGIC -- Source: Gold Customer Dimension
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(loyalty_tier, 'Unknown') AS loyalty_tier,
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers
# MAGIC FROM customer_analytics.gold.dim_customer
# MAGIC GROUP BY COALESCE(loyalty_tier, 'Unknown')
# MAGIC ORDER BY total_customers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 3 – Customers by Location
# MAGIC SQL calculation: GROUP BY state and COUNT(DISTINCT customer_id)
# MAGIC - Groups customers by their state.
# MAGIC - Counts customers in each state.
# MAGIC - Sorts states from the highest customer count to the lowest.
# MAGIC ## "This helps us identify which states have the highest number of customers."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Customer Distribution by State
# MAGIC -- Purpose: Identify states with the highest customer concentration
# MAGIC -- Source: Gold Customer Dimension
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(state, 'Unknown') AS state,
# MAGIC     COUNT(DISTINCT customer_id) AS total_customers
# MAGIC FROM customer_analytics.gold.dim_customer
# MAGIC GROUP BY COALESCE(state, 'Unknown')
# MAGIC ORDER BY total_customers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC #Website Engagement KPIs
# MAGIC KPI 4 – Total Website Events
# MAGIC SQL calculation: COUNT(event_id)
# MAGIC - Counts all website interaction records.
# MAGIC - Each event represents an activity, such as a page view or click.
# MAGIC ## "This tells us the total number of interactions recorded on our website."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Total Website Events
# MAGIC -- Purpose: Count all recorded website interactions
# MAGIC -- Source: Gold Clickstream Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(event_id) AS total_website_events
# MAGIC FROM customer_analytics.gold.fact_clickstream;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 5 – Total Website Sessions
# MAGIC SQL calculation: COUNT(DISTINCT session_id)
# MAGIC - Counts unique website sessions.
# MAGIC - If a visitor performs multiple actions within one session, that session is counted only once.
# MAGIC ## "This tells us how many unique browsing sessions took place on our website."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Total Website Sessions
# MAGIC -- Purpose: Count unique website sessions
# MAGIC -- Source: Gold Clickstream Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT session_id) AS total_sessions
# MAGIC FROM customer_analytics.gold.fact_clickstream;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 6 – Website Events by Event Type
# MAGIC SQL calculation: GROUP BY event_type and COUNT(event_id)
# MAGIC - Groups website events by their activity type.
# MAGIC - Counts how many times each event occurred.
# MAGIC ## "This helps us understand what visitors do most frequently, such as viewing pages or clicking products."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Website Events by Event Type
# MAGIC -- Purpose: Understand the types of interactions performed by visitors
# MAGIC -- Source: Gold Clickstream Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(event_type, 'Unknown') AS event_type,
# MAGIC     COUNT(event_id) AS total_events
# MAGIC FROM customer_analytics.gold.fact_clickstream
# MAGIC GROUP BY COALESCE(event_type, 'Unknown')
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 7 – Daily Website Events
# MAGIC SQL calculation: GROUP BY event_date and COUNT(event_id)
# MAGIC - Groups website events by calendar date.
# MAGIC - Counts the total events for each date.
# MAGIC - Displays the results chronologically.
# MAGIC ## "This chart shows how website engagement changes over time and helps us identify increases or decreases in activity."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Daily Website Events
# MAGIC -- Purpose: Track website engagement trends over time
# MAGIC -- Source: Gold Clickstream Fact
# MAGIC
# MAGIC SELECT
# MAGIC     event_date,
# MAGIC     COUNT(event_id) AS total_events
# MAGIC FROM customer_analytics.gold.fact_clickstream
# MAGIC GROUP BY event_date
# MAGIC ORDER BY event_date;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 8 – Events by Device Type
# MAGIC SQL calculation: GROUP BY device_type and COUNT(event_id)
# MAGIC - Groups events by device, such as mobile, desktop, or tablet.
# MAGIC - Counts the website events recorded for each device.
# MAGIC ## "This helps us understand which devices customers use most when interacting with our website."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Website Events by Device
# MAGIC -- Purpose: Understand which devices customers use to access the website
# MAGIC -- Source: Gold Clickstream Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(device_type, 'Unknown') AS device_type,
# MAGIC     COUNT(event_id) AS total_events
# MAGIC FROM customer_analytics.gold.fact_clickstream
# MAGIC GROUP BY COALESCE(device_type, 'Unknown')
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 9 – Total Support Tickets
# MAGIC SQL calculation: COUNT(ticket_id)
# MAGIC - Counts all recorded support ticket IDs.
# MAGIC - Each ticket represents one customer support request.
# MAGIC ## "This shows the total number of support requests received by the company."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Total Support Tickets
# MAGIC -- Purpose: Count all recorded customer support tickets
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(ticket_id) AS total_support_tickets
# MAGIC FROM customer_analytics.gold.fact_support_tickets;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 10 – Open Support Tickets
# MAGIC SQL calculation: COUNT(ticket_id) with WHERE LOWER(TRIM(status)) = 'open'
# MAGIC - First, filters tickets whose status is Open.
# MAGIC - TRIM removes extra spaces.
# MAGIC - LOWER makes the comparison case-insensitive.
# MAGIC - Counts the remaining tickets.
# MAGIC ## "This shows how many support tickets are currently marked as Open and may require attention."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Open Support Tickets
# MAGIC -- Purpose: Count tickets that are currently marked as open
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(ticket_id) AS open_support_tickets
# MAGIC FROM customer_analytics.gold.fact_support_tickets
# MAGIC WHERE LOWER(TRIM(status)) = 'open';

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 11 – Tickets by Status
# MAGIC SQL calculation: GROUP BY status and COUNT(ticket_id)
# MAGIC - Groups tickets by their status, such as Open, Closed, or In Progress.
# MAGIC - Counts tickets in each status.
# MAGIC ## "This helps the support team understand how many tickets are open, resolved, or still being processed."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Support Tickets by Status
# MAGIC -- Purpose: Understand the distribution of tickets by their current status
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(status, 'Unknown') AS ticket_status,
# MAGIC     COUNT(ticket_id) AS total_tickets
# MAGIC FROM customer_analytics.gold.fact_support_tickets
# MAGIC GROUP BY COALESCE(status, 'Unknown')
# MAGIC ORDER BY total_tickets DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 12 – Tickets by Priority
# MAGIC SQL calculation: GROUP BY priority and COUNT(ticket_id)
# MAGIC - Groups tickets according to their priority.
# MAGIC - Counts how many tickets fall into each priority category.
# MAGIC ## "This helps identify the volume of high-priority issues so the support team can prioritize its workload."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Support Tickets by Priority
# MAGIC -- Purpose: Understand the volume of low, medium, high, and critical tickets
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(priority, 'Unknown') AS ticket_priority,
# MAGIC     COUNT(ticket_id) AS total_tickets
# MAGIC FROM customer_analytics.gold.fact_support_tickets
# MAGIC GROUP BY COALESCE(priority, 'Unknown')
# MAGIC ORDER BY total_tickets DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Average Ticket Resolution Time
# MAGIC -- Purpose: Measure the average time taken to resolve support tickets
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC -- Exclude unresolved tickets because they do not have a resolution time
# MAGIC
# MAGIC SELECT
# MAGIC     ROUND(AVG(resolution_hours), 2) AS avg_resolution_hours
# MAGIC FROM customer_analytics.gold.fact_support_tickets
# MAGIC WHERE resolved_at IS NOT NULL
# MAGIC   AND resolution_hours IS NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 13 – Average Resolution Time
# MAGIC SQL calculation: AVG(resolution_hours)
# MAGIC - Considers tickets with a recorded resolution timestamp and resolution duration.
# MAGIC - Adds the resolution hours and divides by the number of eligible tickets.
# MAGIC - Displays the average in hours.
# MAGIC ##  "This tells us the average time taken by the support team to resolve tickets. A lower average generally indicates faster resolution."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Average Customer Satisfaction Rating
# MAGIC -- Purpose: Measure average customer feedback on resolved support interactions
# MAGIC -- Source: Gold Support Ticket Fact
# MAGIC
# MAGIC SELECT
# MAGIC     ROUND(AVG(customer_rating), 2) AS avg_customer_rating
# MAGIC FROM customer_analytics.gold.fact_support_tickets
# MAGIC WHERE customer_rating IS NOT NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 14 – Average Customer Rating
# MAGIC SQL calculation: AVG(customer_rating)
# MAGIC - Takes all available customer ratings.
# MAGIC - Adds the ratings and divides by the number of non-null ratings.
# MAGIC ## "This measures the average customer feedback rating received for support interactions."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Customer Activity Summary
# MAGIC -- Purpose: Identify customers based on their website engagement
# MAGIC -- Source: Gold Customer 360 View
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     total_events,
# MAGIC     total_sessions,
# MAGIC     last_activity_timestamp
# MAGIC FROM customer_analytics.gold.customer_360
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer 360 KPIs
# MAGIC These use our customer_analytics.gold.customer_360 table.
# MAGIC KPI 15 – Customer Activity Summary
# MAGIC SQL calculation: Selects customer-level activity metrics and sorts by total_events DESC.
# MAGIC - Displays each customer's identity and profile.
# MAGIC - Shows total website events and sessions.
# MAGIC - Shows the latest recorded website activity.
# MAGIC - Places the most active customers first.
# MAGIC ## "This gives analysts an individual customer view, showing how frequently each customer interacts with the website."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Customer Activity Summary
# MAGIC -- Purpose: Identify customers based on their website engagement
# MAGIC -- Source: Gold Customer 360 View
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     total_events,
# MAGIC     total_sessions,
# MAGIC     last_activity_timestamp
# MAGIC FROM customer_analytics.gold.customer_360
# MAGIC ORDER BY total_events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 16 – Customers with Open Support Tickets
# MAGIC SQL calculation: WHERE open_tickets > 0
# MAGIC - Filters customers who have at least one open support ticket.
# MAGIC - Displays their total tickets and open tickets.
# MAGIC - Sorts customers by the highest number of open tickets.
# MAGIC ## "This helps us identify customers who currently have unresolved support requests and may need follow-up."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Customers with Open Support Tickets
# MAGIC -- Purpose: Identify customers who currently have unresolved open tickets
# MAGIC -- Source: Gold Customer 360 View
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     first_name,
# MAGIC     last_name,
# MAGIC     total_tickets,
# MAGIC     open_tickets
# MAGIC FROM customer_analytics.gold.customer_360
# MAGIC WHERE open_tickets > 0
# MAGIC ORDER BY open_tickets DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC KPI 17 – Customer 360 Summary
# MAGIC SQL calculation: SUM(), COUNT(), and AVG() over the Customer 360 table.
# MAGIC - Counts customer records.
# MAGIC - Adds website events and sessions across customers.
# MAGIC - Adds support tickets and open tickets.
# MAGIC - Calculates the average customer-level resolution time and rating values.
# MAGIC ## "This combines customer engagement and support information into one overall business summary."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- KPI: Unified Customer Analytics Summary
# MAGIC -- Purpose: Provide an overall view of customer engagement and support activity
# MAGIC -- Source: Gold Customer 360 View
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(customer_id) AS total_customers,
# MAGIC     SUM(total_events) AS total_website_events,
# MAGIC     SUM(total_sessions) AS total_sessions,
# MAGIC     SUM(total_tickets) AS total_support_tickets,
# MAGIC     SUM(open_tickets) AS total_open_tickets,
# MAGIC     ROUND(AVG(avg_resolution_hours), 2) AS avg_resolution_hours,
# MAGIC     ROUND(AVG(avg_customer_rating), 2) AS avg_customer_rating
# MAGIC FROM customer_analytics.gold.customer_360;