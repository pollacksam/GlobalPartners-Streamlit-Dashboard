# GlobalPartners Restaurant Analytics Platform

An end-to-end data engineering and business analytics project that transforms restaurant transactions into customer, sales and operational insights using AWS and Streamlit.

## Project Overview

The platform separates ingestion, transformation, metric computation and presentation. Business calculations run upstream in PySpark, while Streamlit reads a consistent published release from Amazon S3. The dashboard supports customer analytics, sales and revenue, restaurant performance, and data quality diagnostics.

| Technology | Responsibility |
| --- | --- |
| SQL Server / Amazon RDS | Transactional source |
| AWS Glue / PySpark | Extraction, transformation and metric computation |
| Amazon S3 / Parquet | Versioned analytical storage |
| Lambda / DynamoDB | Checkpoint-based recovery and state coordination |
| EventBridge / SNS / CloudWatch | Monitoring and failure notifications |
| IAM / Secrets Manager | Access control and credential management |
| Streamlit / pandas / Plotly | Interactive analytics |
| GitHub Actions | Compilation, unit testing and dependency validation |

## Architecture Overview

![Pipeline system design](pipeline-system-design.png)

```mermaid
flowchart TD
    A[SQL Server on RDS] --> B[Bronze extraction]
    B --> C[Silver order items]
    B --> D[Silver item options]
    C --> E[Gold metrics]
    D --> E
    E --> F[Published Gold release manifest]
    F --> G[Streamlit dashboard]
    H[Recovery controller] -. selective recovery .-> C
    H -. selective recovery .-> D
    H -. selective recovery .-> E
    I[DynamoDB recovery state] --- H
    J[EventBridge monitor] --> H
```

## Exploratory Analysis.

I ran my initial exploratory analysis in Jupyter Notebook to read into the three raw CSV files and gather a better understanding of each file’s schema, relationships, data quality, and usability. Below is a summary of each table’s findings.

### order_items.csv (203,519 records).

This table captures transactional-level data for each item in a customer’s order. The schema is provided below:

|     Column Name     |   Data Type  |                      Description                     |
|:-------------------:|:------------:|:----------------------------------------------------:|
| app_name            | String       | Name of the ordering platform or channel used        |
| restaurant_id       | String / Int | Unique identifier for the restaurant                 |
| creation_time_utc   | Timestamp    | Timestamp of when the order was placed (UTC)         |
| order_id            | String / Int | Unique identifier for the order                      |
| user_id             | String / Int | Unique identifier for the customer placing the order |
| printed_card_number | String       | Tokenized or masked loyalty card number              |
| is_loyalty          | Boolean      | Flag indicating loyalty membership (True/False)      |
| currency            | String       | Currency of the transaction (e.g., USD)              |
| lineitem_id         | String / Int | Unique identifier for the specific item in the order |
| item_category       | String       | Category of the item (e.g., Beverage, Entree, etc.)  |
| item_name           | String       | Name of the item                                     |
| item_price          | Decimal      | Unit price of the item                               |
| item_quantity       | Integer      | Quantity of the item purchased                       |

Most of this data was fully intact, with every record containing a non-null app_name, restaurant_id, creation_time_utc, order_id, is_loyalty, currency, item_price, and item_quantity value. The user_id field had an 8.75% null rate, meaning that we wouldn’t be able to capture 8.75% of the transactional-level data available in the dataset for customer-level metrics. However, considering the requirement for customer-independent sales & revenue metrics, I chose to include these null records in the gold layer dataset for analysis. Customer-level metrics exclude unidentified customers, while customer-independent sales metrics retain their revenue.

It’s also worth mentioning that 1 record had a null user_id, lineitem_id, item_category, and item_name, and had 0 values for item_price and item_quantity. Since this record wouldn’t help derive any meaningful insights into the overall dataset, I decided to delete this record in the silver transformation layer of my architecture design. No duplicate records were detected.

From a data quality perspective, I noticed several item_category values were repeated or mistyped across several different restaurants (e.g., “Kid’s” vs “Kids”, “Chilaquiles*” vs “Chilaquiles”, etc.). These inconsistent item_category values were standardized in the silver transformation layer before metrics were summarized in the dashboard. Additionally, when checking for outliers across my quantitative fields, item_price had 343 outlier values while item_quantity had 206 outlier values, all of which were at least 3 standard deviations above the fields’ means. Additionally, there were 156 $0 item_price values, leading me to question the integrity of these customer orders. Causes for these outliers could range from system overcharges upon checkout, restaurant price input errors, or customer order input errors. Additionally, it’s possible that some of these high order item_price and item_quantity values are truly abnormally high and should be considered toward the insights gathered in the metrics. These outliers and data quality concerns are highlighted in the Data Quality & Diagnostics section of the dashboard.

### order_items_options.csv (193,017 records).

This table details add-ons, customizations, or modifiers associated with order items. The schema is provided below:

|    Column Name    |   Data Type  |                      Description                      |
|:-----------------:|:------------:|:-----------------------------------------------------:|
| order_id          | String / Int | Identifier linking to the parent order                |
| lineitem_id       | String / Int | Identifier linking to the specific order item         |
| option_group_name | String       | Group category for options (e.g., Size, Toppings)     |
| option_name       | String       | Selected option or customization (e.g., Extra Cheese) |
| option_price      | Decimal      | Price of the option (negative if it's a discount)     |
| option_quantity   | Integer      | Number of times the option was added                  |

This table’s data was fully intact with no null values across all records. Additionally, no duplicate records were detected. The main goal for the use of this table was to join order-level add-ons to each order_id within the order_items table to capture total revenue generated. Similar to the order_items item_price field, there were 1,398 outliers in the option_price values, at least 3 standard deviations above the mean. Furthermore, several order_option values have a 100% outlier rate, with 15/18 options having at least a 50% outlier rate. However, outlier prices ranged from $3-$8 and represent add-ons and modifications to processed customer orders. Therefore, I concluded that these outliers weren’t worth investigating further and could be included in the final analysis. Additionally, while I did have initial concerns over several repeated or mistyped values in the option_group_name and option_name fields, I decided to simply exclude these fields in my silver transformation layer as they were not necessary for the final metrics calculations. Rather, I needed the order_id, lineitem_id, option_price, and option_quantity fields to calculate additional revenue generated from order modifications.

### date_dim.csv (365 records).

This table gives daily calendar data for time-based joins and calendar aggregations. The schema is provided below:

|  Column Name | Data Type |                     Description                     |
|:------------:|:---------:|:---------------------------------------------------:|
| date_key     | Date      | Full calendar date                                  |
| day_of_week  | String    | Day of the week (e.g., Monday)                      |
| week         | Integer   | Week number in the year                             |
| month        | String    | Month name (e.g., January)                          |
| year         | Integer   | Calendar year                                       |
| is_weekend   | Boolean   | Whether the date falls on a weekend                 |
| is_holiday   | Boolean   | Flag indicating if the date is a recognized holiday |
| holiday_name | String    | Name of the Holiday                                 |

This table’s data was also fully intact with no null values across all records. Additionally, no duplicate records were detected. However, considering the inclusion of valid UTC timestamps across every record in the order_items table, as well as no need for holiday identification in the final metric analysis, I decided to exclude this table from my gold layer to reduce ingestion costs and improve overall dashboard performance.

## Data Pipeline Architecture.

My pipeline follows a medallion architecture that integrates Microsoft SQL Server, AWS Glue, Amazon S3, and Streamlit. The SQL Server database is hosted in Amazon RDS, with database credentials securely managed through AWS Secrets Manager.

- **Bronze Layer:** Extracts raw SQL Server tables and stores them in Amazon S3.
- **Silver Layer:** Standardizes schemas, cleans inconsistent values, removes unnecessary fields, and prepares transactional data for analysis.
- **Gold Layer:** Joins transformed datasets and uses PySpark to precompute eight analytical datasets covering customer metrics, CLV, RFM, churn, loyalty, sales trends, restaurant performance, and restaurant anomalies.
- **Presentation Layer:** Uses Streamlit to visualize analytical datasets stored in Amazon S3, reducing dashboard-side computation by performing business metric calculations upstream.

The pipeline uses versioned Parquet datasets and release manifests to support data lineage, reproducible execution, and selective failure recovery.

## Workflow Orchestration and Failure Recovery.

I built an AWS Glue workflow to orchestrate the Bronze, Silver, and Gold jobs using dependency-based triggers. The two Silver jobs execute in parallel following successful Bronze ingestion, while the Gold job executes only after both Silver jobs succeed. The workflow is designed to support daily data refreshes and is currently initiated manually. AWS EventBridge and SNS provide email notifications in the event of job failures.

To improve pipeline resilience, reduce unnecessary compute costs, and preserve data integrity, I implemented a checkpoint-based failure recovery mechanism using the following AWS services and design principles:

- **AWS Lambda:** Orchestrates recovery by selectively re-executing unsuccessful jobs and their required downstream dependencies.
- **Amazon DynamoDB:** Maintains recovery state, enforces recovery attempt limits, and coordinates controller executions through conditional locking.
- **Amazon S3:** Stores versioned datasets, immutable release manifests, and SHA-256 metadata hashes to preserve data lineage and validate recovery inputs.
- **AWS EventBridge:** Monitors active recovery attempts every minute and advances execution as job dependencies are satisfied.
- **AWS IAM:** Restricts recovery permissions and protects controller-owned authorization metadata from unauthorized modification.

Each Glue job supports one native retry, followed by a maximum of one controller-managed recovery attempt per logical workflow. Recovery reuses previously committed datasets rather than repeating successful upstream jobs or performing a fresh SQL Server extraction.

### Failure Recovery Validation.

I validated the implementation through 36 automated unit tests and 39 live AWS validation checks. During a controlled failure scenario, I intentionally stopped one Silver job and successfully recovered the pipeline without re-executing the Bronze job or the successful Silver job.

| Validation Metric | Result |
| --- | --- |
| Automated unit tests | 36/36 passed |
| Live recovery validation checks | 39/39 passed |
| Controller recovery attempts | 1 |
| Unnecessary upstream job executions | 0 |
| Gold datasets successfully recovered | 8/8 |
| Gold output record count discrepancies | 0 |
| Final recovery status | RECOVERED |

All eight recovered Gold datasets matched the record counts of the successful normal workflow execution, demonstrating successful selective recovery, dependency enforcement, and metadata integrity.

Recovery is currently initiated manually, with subsequent recovery orchestration and monitoring handled automatically.

### Encryption

To maintain full encryption of the tools used within this pipeline, I had to create an AWS Secret for my Microsoft SQL Server credentials, minimum-permissions IAM roles for data ingestion and transformations, and a secrets.toml file that stores my AWS access key credentials.

I first created a Secret for my admin-level SQL Server credentials. This Secret was called within a custom permission policy for my bronze-layer Glue job assigned IAM role to get and describe. This method of storing the credentials within an AWS Secret and writing a minimum-permission policy only to the IAM role running the bronze-layer Glue job minimizes the Secret’s exposure to security threats and protects sensitive data within my database.

In addition to getting and describing my Secret, I assigned the Glue IAM role to the AmazonS3FullAccess and AWSGlueServiceRole permissions policies as these would be necessary for the Glue job to perform the overwrite commands to my S3 bucket.

Finally, to load my S3 data into Streamlit, I first created a secrets.toml file that stores my AWS access key ID, AWS secret access key, and AWS default region. This file was then called using Streamlit’s built-in function st.secrets[] so as to avoid writing sensitive AWS keys into my GitHub public repo. To confirm security for the AWS keys, I also ensure to list my secrets.toml file in my .gitignore file, preventing the file from pushing to my repo.

## Metrics

### Customer Lifetime Value (CLV).

The below description summarizes my reasoning behind the addition of the Data Quality Filter feature in the Customer Analytics dashboard section.

When first analyzing the Customer Lifetime Value (CLV) metrics in the dashboard, which calculates each customer’s total lifetime spend across the order_items and order_item_options datasets, I noticed a few outlier customers with unusually high lifetime spend figures. Specifically, the top two customers in CLV had spent approximately $4.88 million combined, or 62.8% of the entire customer revenue. I wanted to dig deeper into this to see if there was an issue with how the values were being calculated, or if these were simply high-spending customers.

I first looked at the top 10 customer spending figures more closely, specifically outlining how many total orders each customer placed, what the average order value was worth, their largest order values, timestamp comparisons between their first and last purchases made, and the number of restaurants they ordered from. Next, I looked at the top 20 highest-revenue orders placed within the dataset to see if any individual orders stood out. Sure enough, the top two customers placed individual orders totalling $2,500,000.00 and $2,313,419.00, making up $4.813 million of the $4.88 million they spent altogether. Checking the $2.5 million order, the diagnostic details highlight that the order was placed at one restaurant in which 500 bowls were ordered at $5,000 per item. In the $2.3 million order, the user ordered a combination of items at the same single restaurant, including 500 smoothies at $3,500 per item and 500 espressos at $1,125 per item.

I also made sure to confirm that these unusually high item quantity and price values were present across all medallion layers and even the SQL Server tables, reassuring the integrity of the raw data throughout the entire pipeline design. These high quantity and price values, therefore, are very likely data input errors within the dataset resulting from incorrect in-app pricing, app ordering system issues, or user input errors when placing orders. Seeing that these customer orders both stem from the same restaurant, I would consider further investigating the data integrity of this restaurant’s menu pricing and order history before deriving any more conclusions from this restaurant’s order sales. This investigation is summarized in the Data Quality & Diagnostics section of the dashboard.

### Customer Segmentation and Behavior.

For the customer segmentation and behavior analysis, I calculated three metrics for each valid user_id in the order_items dataset: recency, frequency, and monetary. Recency (R) measures the days since each customer’s most recent purchase. Frequency (F) measures the number of distinct purchases made in the selected period. Monetary (M) measures the total revenue generated per customer in the selected period. Each customer received a score ranging from 1 through 5 for each metric based on their relative position among all customers. Using these scores, I wanted to identify certain segments of customers, including VIPs, whose RFM scores are each at least 4, new customers, who have an R score of at least 4 and an F score of at most 2, and churn risk customers, who have an R score of at most 2 and an F score of at most 2.

### Customer Churn Indicators.

For churn indicators, I built a customer activity overview to more easily identify at-risk customers. I calculated three separate metrics for this: number of days since last order, average gap in days between orders, and percent change in spending over the last N periods. Using these metrics, I was able to identify which customers are considered ‘active’ (customers who have placed an order in the last 30 days of the dataset), those worth monitoring (customers who have placed an order more than 30 days but less than 45 days since the last date of the dataset), and those ‘at risk’ (customers with no spending in the last 45 days of the dataset).

### Sales Trend Monitoring.

I also built a sales performance overview that generates time-based summaries to analyze sales patterns with optional granularity filters. Sales were aggregated on the daily, weekly, and monthly levels and can be broken down by restaurant_id, item_category, and time of day (morning, afternoon, evening, or overnight). Based on the previous data quality investigation regarding anomalous order item quantities and prices, I added a filter to exclude the same 12 anomalous line items from the overview. This provides stakeholders the option to more meaningfully investigate the sales performance overview without the anomalous orders skewing the results.

### Loyalty Program Impact.

To couple the sales performance overview, I included a comparison between loyalty members vs non-members spend and engagement. I created an additional optional filter in the sales performance overview that allows the user to filter on loyalty status. I also included a tabular summary of loyalty member vs non-member total customers, average lifetime spend per customer, average orders per customer, repeat customers, and repeat customer rate. Note that all customer-level metrics are calculated using only non-null user_id order values, while total sales figures include revenue earned from null user_id values.

### Top-Performing Locations.

Finally, I identified the top 10 best and worst performing locations by calculating restaurant-level total revenue, average order value, and granular-level order trends. Restaurant location rankings were determined by total revenue generated. These rankings are visually summarized using bar charts and detailed tables. I also included a restaurant-level anomaly analysis to further dive into the restaurants from which the anomalous order records were ordered from. This analysis provides additional context into the decision to flag anomalous records within the dataset as well as actionable insights to take with the restaurants that appear in this analysis.

### Pricing & Discount Effectiveness

While not included in my final dashboard, I wanted to note the request for discounted pricing metrics and why they were not analyzed. Discounts are considered as any option_price value < 0. However, when performing the exploratory data analysis, I concluded that there were no option_price values that met this criteria. Therefore, we had a source data limitation to be able to perform any sort of discount effectiveness analysis, hence my decision to exclude these metrics from the final dashboard.

## Consistent Dataset Publication

The Gold job publishes eight datasets under execution-specific paths. The dashboard resolves `gold/current.json` once per cached release and uses the dataset paths and upstream lineage recorded in that manifest. It validates release identity, expected paths and record counts rather than combining independently updated legacy folders. Failed or incomplete processing should not be treated as a new published release. Diagnostic views use the Bronze and Silver inputs associated with the same Gold release.

| Gold dataset | Validated reference row count |
| --- | ---: |
| customer-metrics | 203,518 |
| clv | 40,348 |
| rfm | 60,522 |
| churn | 60,522 |
| sales-trends | 171,415 |
| loyalty | 20,174 |
| restaurant-performance | 28 |
| restaurant-anomaly-summary | 5 |

These are reference counts from the validated dataset, not fixed expectations for future source refreshes. Analytical datasets can contain multiple filter or period variants per customer.

## Security and Cost Optimization

- The Streamlit identity reads the published release pointer and versioned dataset prefixes, with prefix-restricted listing. Legacy dataset access was removed and all four dashboard sections remained functional.
- RDS is stopped between extraction runs. Dashboard operation does not require a running source database. Storage and backup charges may continue, and AWS automatically restarts stopped instances after seven days.
- Glue uses two G.1X workers per job, a 30-minute timeout and one native retry. Bookmarks are disabled for full-refresh processing.
- S3 versioning is enabled. Incomplete multipart uploads expire after seven days; noncurrent legacy Bronze and Silver object versions expire after 90 days. Versioned release datasets and recovery metadata have no automatic expiration.
- CloudWatch job and recovery Lambda logs are retained for 90 days; interactive Glue session logs for 30 days.
- Historical release cleanup is deferred to protect lineage. Actual billed savings have not been measured.

## Repository Structure

```text
.github/workflows/ci.yml       CI checks
app.py                         Streamlit application
etl-files/                     Bronze, Silver and Gold job scripts
recovery/                      Controller and authorization helper
tests/                         Recovery unit tests
scripts/                       Recovery preparation utility
exploratory-analysis/          Jupyter exploratory analysis
requirements.txt               Application dependencies
OPERATIONS.md                  Operational runbook
```

## Local Development and Deployment

Use Python 3.14 to match CI and the deployed Streamlit runtime. From the repository root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
$env:PYTHONPATH = "$PWD\recovery"
$env:AWS_ACCESS_KEY_ID = "testing"
$env:AWS_SECRET_ACCESS_KEY = "testing"
$env:AWS_SESSION_TOKEN = "testing"
$env:AWS_DEFAULT_REGION = "us-east-1"
$env:AWS_EC2_METADATA_DISABLED = "true"
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py" -v
```

The test credentials above are dummy values for mocked tests only. Use a separate clean terminal for application execution. Configure local `.streamlit/secrets.toml` or Streamlit Cloud secrets with authorized read-only AWS credentials and the deployment region; never commit real credentials. Start the application with `.\.venv\Scripts\python.exe -m streamlit run app.py`.

GitHub Actions checks compilation, the recovery unit suite and dependency consistency. Deploy application changes only after reviewing the diff and passing CI; verify the live dashboard after deployment or reboot. AWS infrastructure changes are managed separately from application deployment.

## Operational Scope and Limitations

Recovery initiation and normal refreshes are manual. EventBridge advances existing recovery attempts but does not automatically discover every failed original workflow. Recovery requires a committed Bronze checkpoint; it does not replace a failed initial extraction. The controller is bounded by attempt limits and deadlines. This is a validated project implementation, not a claim of unattended production availability or comprehensive disaster recovery. See [OPERATIONS.md](OPERATIONS.md) for maintenance, validation and rollback guidance.

## Final Operational Validation

The final read-only production audit was completed on December 21, 2026.

| Validation Metric | Result |
| --- | --- |
| Production audit sections | 11/11 passed |
| Automated recovery unit tests | 36/36 passed |
| Historical live recovery checks | 39/39 passed |
| Gold dataset record count matches | 8/8 |
| Gold manifest record count discrepancies | 0 |
| Active Glue executions | 0 |
| Unresolved recovery attempts | 0 |
| Streamlit dashboard sections validated | 4/4 |
| RDS shutdown | Confirmed |
| S3 lifecycle and log retention | Verified |
| Streamlit least-privilege access | Verified |

The production dashboard remains functional while the source RDS
instance is stopped. Recovery infrastructure remains enabled, and
published versioned datasets remain available for analytics.
