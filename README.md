# Banking Data Pipeline with PySpark and PostgreSQL

## Project Description

This project aims to build an ETL (Extract, Transform, Load) pipeline using PySpark and PostgreSQL to process banking-related data from multiple sources.

The pipeline extracts data from a CSV file and PostgreSQL database tables, performs data cleaning and transformation, and loads the processed data into a PostgreSQL database for analytics and reporting purposes.

The final output consists of five clean and standardized tables:

* customers
* transactions
* education_status
* marital_status
* marketing_campaign_deposit

These tables can be used for customer analytics, transaction analysis, and marketing campaign evaluation.

---

# Business Objective

The purpose of this project is to centralize and standardize banking data from multiple sources into a structured PostgreSQL database.

The resulting dataset can support:

* Customer profiling
* Transaction analysis
* Marketing campaign analysis
* Business intelligence reporting
* Dashboard development

---

# Data Sources

The project uses two different data sources.

## 1. CSV Source

### new_bank_transaction.csv

This CSV file contains both customer information and transaction information in a single dataset.

Example columns:

| Column                  |
| ----------------------- |
| TransactionID           |
| CustomerID              |
| CustomerDOB             |
| CustGender              |
| CustLocation            |
| CustAccountBalance      |
| TransactionDate         |
| TransactionTime         |
| TransactionAmount (INR) |

During the transformation process, this dataset is split into two separate tables:

### customers

Customer master data:

* customer_id
* birth_date
* gender
* location
* account_balance

### transactions

Transaction data:

* transaction_id
* customer_id
* transaction_date
* transaction_time
* transaction_amount

---

## 2. PostgreSQL Database Source

The project also extracts data from three PostgreSQL tables.

### education_status

Reference table containing customer education levels.

Example:

| id | value     |
| -- | --------- |
| 1  | Primary   |
| 2  | Secondary |
| 3  | Tertiary  |

---

### marital_status

Reference table containing customer marital status information.

Example:

| id | value    |
| -- | -------- |
| 1  | Single   |
| 2  | Married  |
| 3  | Divorced |

---

### marketing_campaign_deposit

Marketing campaign dataset containing information about customer interactions and campaign results.

Example columns:

* load_data_id
* age
* job
* marital_id
* education_id
* default
* housing
* loan
* duration
* duration
* campaign
* pdays
* previous
* poutcome
* subscribed_deposit
* created_at
* updated_at

---

# Problem Statement

Organizations often face challenges when processing data from multiple systems and formats.

## 1. Data Distributed Across Multiple Sources

Data is stored in:

* CSV files
* PostgreSQL tables

Integrating data from different sources requires a consistent ETL process.

---

## 2. Data Quality Issues

Raw datasets may contain:

* Duplicate records
* Inconsistent date formats
* Unstandardized text values
* Invalid numeric formats

Examples:

Date formats:

* 1/5/1990
* 01/05/90

Currency values:

* 10,000
* 10000

These inconsistencies make analysis difficult.

---

## 3. Non-Analytical Data Structure

The source CSV combines customer information and transaction information into a single file.

This structure is not ideal for analytics because:

* Customer data is repeated for every transaction.
* Data redundancy increases storage requirements.
* Reporting becomes less efficient.

The dataset must therefore be normalized into separate tables.

---

## 4. Scalability Challenges

Large datasets can cause:

* Slow processing times
* Increased memory usage
* Difficulties in handling future data growth
  PySpark is used to address these challenges through distributed data processing.

---

# Solution Approach

The solution is implemented using an ETL pipeline built with PySpark.

## Extract

Data is extracted from:

### CSV Source

* new_bank_transaction.csv

### PostgreSQL Source

* education_status
* marital_status
* marketing_campaign_deposit

---

## Transform

Several transformations are performed to improve data quality and consistency.

### customers

Transformations:

* Select customer-related columns
* Remove duplicate records
* Standardize birth date formats
* Fix invalid future birth years
* Standardize gender values
* Clean account balance values
* Convert data types

---

### transactions

Transformations:

* Select transaction-related columns
* Remove duplicate records
* Standardize transaction dates
* Fix invalid future years
* Standardize transaction time format
* Clean transaction amount values
* Convert data types

---

### education_status

Transformations:

* Remove duplicate records
* Trim whitespace

---

### marital_status

Transformations:

* Remove duplicate records
* Trim whitespace

---

### marketing_campaign_deposit

Transformations:

* Remove duplicate records
* Clean balance column
* Convert balance to numeric type
* Create duration_in_year column
* Rename columns:

  * pdays → days_since_last_campaign
  * previous → previous_campaign_contacts
  * poutcome → previous_campaign_outcome

---

## Load

The transformed datasets are loaded into PostgreSQL.

Output tables:

* customers
* transactions
* education_status
* marital_status
* marketing_campaign_deposit

These tables are ready for analytical workloads and dashboard development.

---

# Data Pipeline Design

```text
![alt text](image.png)
---

# Data Quality Checks

The ETL process includes:

* Duplicate removal
* Date validation
* Date standardization
* Numeric validation
* Numeric standardization
* String trimming
* Column renaming
* Data type conversion

---

# Technologies Used

* Python
* PySpark
* PostgreSQL
* Docker
* Git
* GitHub

---

# Final Output Tables

After the ETL process, the following tables are available in PostgreSQL:

| Table Name                 |
| -------------------------- |
| customers                  |
| transactions               |
| education_status           |
| marital_status             |
| marketing_campaign_deposit |

These tables can be used for:

* Customer analytics
* Transaction reporting
* Marketing campaign analysis
* Business intelligence dashboards
* Data visualization projects
