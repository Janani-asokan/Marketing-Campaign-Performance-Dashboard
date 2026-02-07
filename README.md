Marketing Campaign Performance Dashboard Business Problem
Marketing teams run campaigns across multiple platforms — Facebook, Google Ads, LinkedIn, and YouTube — but performance data is scattered, inconsistent, and delayed.
Executives want:

Unified view of ad spend, clicks, conversions, and ROI across platforms.
Ability to drill down by region, product, and campaign type.
Automated daily refresh (no more Excel merges).
Your goal as a Data Engineer:
Build a data lakehouse pipeline that:

Ingests campaign data from multiple APIs/files.
Cleans, harmonizes, and aggregates it into Delta tables.
Serves it to Power BI for visualization.
Architecture Overview
          ┌─────────────────────┐
          │   Data Sources       │
          │ FB Ads, Google Ads,  │
          │ LinkedIn, YouTube    │
          └────────┬─────────────┘
                   │ (APIs / CSVs)
                   ▼
         ┌─────────────────────┐
         │ Ingestion Layer     │  → Databricks Autoloader / ADF
         └────────┬────────────┘
                   ▼
         ┌─────────────────────┐
         │ Raw (Bronze) Layer  │  → Delta tables
         └────────┬────────────┘
                   ▼
         ┌─────────────────────┐
         │ Transform (Silver)  │  → Spark clean, harmonize schemas
         └────────┬────────────┘
                   ▼
         ┌─────────────────────┐
         │ Aggregated (Gold)   │  → KPIs, metrics
         └────────┬────────────┘
                   ▼
         ┌─────────────────────┐
         │ Power BI Dashboard  │
         └─────────────────────┘
Tech Stack

| Layer           | Tool                                | Purpose                              |
| --------------- | ----------------------------------- | ------------------------------------ |
| Storage         | **Delta Lake on Databricks**        | Scalable data lakehouse              |
| Processing      | **PySpark (Databricks notebooks)**  | Transformations, joins, aggregations |
| Orchestration   | **Databricks Jobs / ADF pipelines** | Scheduling daily runs                |
| Ingestion       | **REST APIs / CSV uploads**         | Multi-source ingestion               |
| Serving         | **Databricks SQL / Power BI**       | BI and dashboards                    |
| Version Control | **GitHub + CI/CD**                  | Collaboration, automation            |
Data Model (Gold Layer)

Fact Table: fact_campaign_performance

| Column           | Description                    |
| ---------------- | ------------------------------ |
| campaign_id      | Unique ID                      |
| platform         | Ad platform (FB, Google, etc.) |
| date             | Day of activity                |
| impressions      | No. of impressions             |
| clicks           | No. of clicks                  |
| conversions      | Purchases or leads             |
| spend            | Amount spent                   |
| revenue          | Revenue generated              |
| region           | Campaign region                |
| product_category | Product segment                |
| device_type      | Mobile / Web / Tablet          |


Derived KPIs:

CTR (Click Through Rate) = clicks / impressions

CPC (Cost Per Click) = spend / clicks

ROAS (Return on Ad Spend) = revenue / spend
— — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — —

🪄 Implementation Steps
Step 1: Data Ingestion
Each platform’s data comes via CSV/API:

Facebook Ads API
Google Ads CSV exports
LinkedIn Ads reports
Example Python ingestion (Databricks notebook):

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MarketingIngestion").getOrCreate()

# Read raw data from multiple sources
fb_df = spark.read.option("header", True).csv("/mnt/raw/facebook_ads/")
google_df = spark.read.option("header", True).csv("/mnt/raw/google_ads/")

# Add source tags
fb_df = fb_df.withColumn("source", F.lit("Facebook"))
google_df = google_df.withColumn("source", F.lit("Google"))

raw_df = fb_df.unionByName(google_df, allowMissingColumns=True)
raw_df.write.format("delta").mode("overwrite").saveAsTable("bronze.marketing_ads_raw")
Step 2: Data Cleaning & Harmonization
Different platforms use different column names and formats.

| Facebook       | Google     | Standardized    |
| -------------- | ---------- | --------------- |
| `ad_name`      | `campaign` | `campaign_name` |
| `spend_usd`    | `cost`     | `spend`         |
| `clicks_total` | `clicks`   | `clicks`        |
from pyspark.sql.functions import col

df = spark.table("bronze.marketing_ads_raw")

harmonized_df = df.selectExpr(
    "coalesce(ad_name, campaign) as campaign_name",
    "coalesce(spend_usd, cost) as spend",
    "coalesce(clicks_total, clicks) as clicks",
    "impressions",
    "date",
    "source"
)

harmonized_df.write.format("delta").mode("overwrite").saveAsTable("silver.marketing_ads_clean")
Step 3: Aggregation & KPI Calculation
Aggregate to daily metrics per platform:

from pyspark.sql import functions as F

agg_df = (spark.table("silver.marketing_ads_clean")
    .groupBy("source", "date")
    .agg(
        F.sum("spend").alias("total_spend"),
        F.sum("clicks").alias("total_clicks"),
        F.sum("impressions").alias("total_impressions"),
        F.sum("conversions").alias("total_conversions")
    )
    .withColumn("ctr", F.col("total_clicks") / F.col("total_impressions"))
    .withColumn("cpc", F.col("total_spend") / F.col("total_clicks"))
    .withColumn("roas", F.col("total_conversions") / F.col("total_spend"))
)

agg_df.write.format("delta").mode("overwrite").saveAsTable("gold.marketing_campaign_kpis")
Step 4: Data Governance & Quality Checks
Before loading to gold:

Validate schema → Great Expectations checks
Check nulls and threshold breaches
Version datasets → Delta versioning for reproducibility
Example data quality metric:

expectation_suite = {
  "total_spend": "must_be_positive",
  "ctr": "between_0_and_1"
}
Step 5: Power BI Dashboard
Connect Power BI → Databricks SQL warehouse.

Get Aman Nagariya’s stories in your inbox
Join Medium for free to get updates from this writer.

Enter your email
Subscribe
Key Visuals:

📊 ROI trend by platform
📈 Spend vs Revenue
🌍 Performance by region
🔁 CTR & CPC by campaign type
Each metric refreshes automatically from gold tables

— — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — —

🔍 Governance & Observability
Delta Table History → version control & time travel.
Job Monitoring → Databricks Jobs logs + alerts.
Audit Columns: ingestion_date, pipeline_run_id, source_system.
Data Lineage: Unity Catalog or OpenLineage (optional).
— — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — — —

🤖 Optional AI / LLM Add-On
Enhance your project with an AI-powered Insights Assistant:

Use OpenAI API or Hugging Face LLM to summarize trends from KPI data.
Example:
“Facebook’s ROAS dropped by 12% last week due to higher CPC in EMEA.”
Build it in Streamlit:

import openai

prompt = f"Summarize insights from marketing KPIs: {kpi_df.head(5).to_dict()}"

response = openai.ChatCompletion.create(
    model="gpt-4",
    messages=[{"role": "user", "content": prompt}]
)

print(response.choices[0].message["content"])
💼 Business Impact

| Metric                     | Before     | After             |
| -------------------------- | ---------- | ----------------- |
| Campaign reporting latency | 3 days     | Same-day updates  |
| Manual effort              | 8 hrs/week | Automated         |
| ROI accuracy               | 80%        | 97%               |
| Team alignment             | Fragmented | Unified dashboard |
🧠 Key Learnings for You
Building end-to-end ETL on Databricks using Delta architecture.
Harmonizing schema & logic across multiple data sources.
Implementing data quality, governance, and lineage.
Integrating BI + AI for storytelling with data.
Project Extensions
Add real-time spend tracking with Kafka streams.
Integrate ML forecasting (Prophet/XGBoost) for predicting spend and ROI.
Add LLM chatbot to query metrics (“What’s CTR for LinkedIn last week?”).
