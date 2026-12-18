# Building a Data Lakehouse with AWS Lake Formation and Apache Iceberg

An end-to-end data engineering project that implements a medallion Data Lakehouse for a retailer of scale models of classic cars and other transportation media. The pipeline ingests relational data from Amazon RDS (MySQL) and JSON product ratings from a streaming sink in Amazon S3, transforms the data with AWS Glue and PySpark, and stores curated datasets in Parquet and Apache Iceberg format. Amazon Athena creates business objects for reporting and analytical needs, while AWS Lake Formation grants the Machine Learning team read-only access to the `ratings_for_ml` table.

## Run the notebook locally

From the project root, use Python 3.11 and Java 11 or 17. The first setup downloads PySpark and a checksum-verified Iceberg runtime. It requires pip, curl and sha256sum.

```bash
./scripts/setup.sh --local
```

Open [retail_lakehouse.ipynb](retail_lakehouse.ipynb) in the same Python environment and choose **Restart Kernel and Run All Cells**. To save a separate executed copy from the terminal, run

```bash
python3 -m jupyter nbconvert --to notebook --execute retail_lakehouse.ipynb \
    --ExecutePreprocessor.timeout=600 --output retail_lakehouse.executed.ipynb
```

Local runs load the eight bundled tables into SQLite and write CSV extracts. Spark runs the shared transformations, schema change, Iceberg merge and snapshot queries. It executes the four SQL files with Spark syntax for string casts and local table names. The notebook prints the temporary directory holding the data. Each run starts fresh.

The local permissions exercise uses a SQLite authorizer on copies of the presentation tables. Only AWS mode verifies IAM, Lake Formation and S3 access. The architecture below describes AWS mode.

With no flags, setup defaults to local in a fresh checkout and keeps the selected mode on subsequent runs. Both `./scripts/setup.sh` and `source scripts/setup.sh` work in Bash. Use `--local` or `--aws` to switch. The existing `--yes` and `--bootstrap-lf-admin` options select AWS mode.

## Business context

The retailer stores historical purchases, product information and customer information in a relational database. The company's website also collects ratings that customers give to different products. This data is delivered by a streaming service to an S3 bucket in JSON format.

The relational and ratings data need to be integrated into a Data Lakehouse to support different analytical needs:

- Analyze the total value of orders by month and year.
- Calculate the average rating and number of reviews for each product.
- Combine product ratings with customer and product information for the Machine Learning team.
- Accommodate changes in the ratings schema and query previous versions of the data.
- Manage access to the business objects through AWS Lake Formation.

## Architecture of the Data Lakehouse

![Architecture of the Data Lakehouse](images/Datalakehouse.png)

The Data Lakehouse uses a medallion architecture to organize the data into three different zones. Amazon S3 provides the storage, AWS Glue provides the computing required to ingest and transform the data, and the Glue Data Catalog makes the curated and presentation tables available to Amazon Athena.

| Layer | Processing | Output |
| --- | --- | --- |
| Data Sources | OLTP database in Amazon RDS and JSON ratings in the source bucket | Eight relational tables and two batches of ratings |
| Landing Zone | RDS Landing and Streaming Landing using AWS Glue | Raw CSV and JSON files |
| Curated Zone | CSV Transformation and JSON Transformation using PySpark | Eight Parquet tables and two Apache Iceberg tables |
| Presentation Zone | SQL queries using Amazon Athena | Four business objects stored as Apache Iceberg tables |
| End Users | Granting Permissions with Lake Formation | Read-only access to `ratings_for_ml` for the Machine Learning team |

### Data Sources

The relational database follows the [MySQL Sample Database](https://www.mysqltutorial.org/mysql-sample-database.aspx) and consists of eight tables: `customers`, `products`, `productlines`, `orders`, `orderdetails`, `payments`, `employees` and `offices`.

The streaming sink contains ratings with `customerNumber`, `productCode` and `productRating`. A subsequent batch introduces `ratingtimestamp`, representing the date at which a customer rated a product. The two batches are stored under `ratings` and `ratings_with_timestamp` in the source bucket.

The source systems use synthetic records included in `data/`. The MySQL records are loaded into Amazon RDS during setup, and both batches of JSON ratings are uploaded to Amazon S3. The batches represent the output of a streaming service; a live streaming service is not required.

### Landing Zone

The Landing Zone stores raw data extracted from both source systems.

- **RDS Landing:** [`batch_ingress.py`](etl/batch_ingress.py) uses an AWS Glue Connection to retrieve the eight tables from the MySQL database. The extracted data is stored as semicolon-delimited CSV files in `landing_zone/rds/`.
- **Streaming Landing:** [`json_ingress.py`](etl/json_ingress.py) retrieves JSON ratings from the source bucket, adds the ingestion timestamp (`ingest_ts`) and stores the records in `landing_zone/json/ratings/`.

The two AWS Glue jobs run in parallel. The transformation jobs begin once the raw data from both sources is available in the Landing Zone.

### Curated Zone

The Curated Zone contains data enriched with metadata, stored in formats suitable for analytical queries and added to the Glue Data Catalog.

**CSV Transformation**

[`batch_transform.py`](etl/batch_transform.py) enforces a predefined schema for each of the eight relational tables, checks the uniqueness of business keys and adds metadata describing the ingestion time and source system. The transformed data is stored in Parquet format with Snappy compression and registered in the Glue Data Catalog.

**JSON Transformation and Apache Iceberg**

[`ratings_to_iceberg.py`](etl/ratings_to_iceberg.py) creates the `ratings` table in Apache Iceberg format. Records are identified by `customernumber` and `productcode`, and subsequent batches are merged into the existing table using `MERGE INTO`. Each customer-product pair retains its latest rating.

[`json_transform.py`](etl/json_transform.py) joins the ratings with the curated `customers` and `products` tables. The resulting `ratings_for_ml` table contains customer information, product characteristics, product ratings and a processing timestamp (`process_ts`). The table is stored in Apache Iceberg format and partitioned by `country`.

### Some Features of Iceberg Format

Apache Iceberg maintains metadata about the schema, partitions, data files and snapshots of a table. These capabilities allow the ratings data to evolve without a complete rewrite of existing data files.

- **Schema Evolution:** [`alter_ratings_table.py`](etl/alter_ratings_table.py) adds the nullable `ratingtimestamp` column to the `ratings` table. The second batch of JSON ratings is ingested and merged into the existing table, updating one rating and inserting a new one. The `ratings_for_ml` table is refreshed using the updated ratings.
- **Versioning with Iceberg:** Amazon Athena queries the `ratings$snapshots` metadata table to retrieve the available snapshot IDs. The `FOR VERSION AS OF` clause allows comparison of the ratings before and after the second batch was processed.

### Presentation Zone

Amazon Athena queries the Curated Zone using the Glue Data Catalog. The business objects are created using `CREATE TABLE AS SELECT` (CTAS) statements and stored in Apache Iceberg format in `presentation_zone`. The SQL definitions are located in [`sql/`](sql/).

| Business object | Description |
| --- | --- |
| `ratings` | The latest rating given by each customer to each product, including the ingestion and rating timestamps. |
| `ratings_for_ml` | Product ratings joined with customer and product information for the Machine Learning team. |
| `sales_report` | Total value of orders by year and month, calculated from the quantity ordered and the price per unit. |
| `ratings_per_product` | Average rating and number of reviews for each product, including products that have not received any ratings. |

The `sales_report` table represents ordered merchandise value, regardless of fulfillment status, rather than recognized revenue. The `ratings_per_product` table uses a left join so that products without ratings retain a review count of zero and a null average rating.

### Granting Permissions with Lake Formation

The Machine Learning team uses `ml_data_lake_user` to query the `ratings_for_ml` table in the Presentation Zone. Lake Formation grants `DESCRIBE` permission on the presentation database and `SELECT` permission on the required table, without granting permission to modify its data or query the other presentation tables.

The `ml_data_lake_user` IAM role uses temporary AWS credentials. The functions in [`scripts/lf_utils.py`](scripts/lf_utils.py) configure database, table and data location permissions. The notebook checks access before and after the permissions are granted.

## Business objects and expected results

The included source data produces the following expected results after the second batch of JSON ratings is processed:

| Business object | Expected result |
| --- | --- |
| `ratings` | Three initial records, followed by four current ratings after one update and one insertion. |
| `ratings_for_ml` | Four records, with each rating matched to a customer and a product. |
| `sales_report` | January 2025: $346.00; February 2025: $350.50. Total: $696.50. |
| `ratings_per_product` | Four products and four current reviews, with one product having no reviews. |

The notebook compares the initial and updated Iceberg snapshots, queries the presentation tables, checks the expected results and visualizes monthly sales and average ratings per product.

## Repository structure

```text
retail-lakehouse/
├── retail_lakehouse.ipynb       # End-to-end Data Lakehouse pipeline
├── README.md
├── data/
│   ├── mysql/                   # Eight relational tables
│   ├── ratings/                 # Initial JSON ratings
│   └── ratings_with_timestamp/  # Ratings with the new timestamp column
├── etl/
│   ├── common.py                # Shared functions and table schemas
│   ├── seed_mysql.py            # MySQL source initialization
│   ├── batch_ingress.py         # RDS Landing
│   ├── json_ingress.py          # Streaming Landing
│   ├── batch_transform.py       # CSV Transformation
│   ├── ratings_to_iceberg.py    # Ratings ingestion into Iceberg
│   ├── json_transform.py        # JSON Transformation
│   └── alter_ratings_table.py   # Schema Evolution
├── sql/
│   ├── ratings.sql
│   ├── ratings_for_ml.sql
│   ├── sales_report.sql
│   └── ratings_per_product.sql
├── terraform/                   # AWS infrastructure definitions
├── scripts/
│   ├── setup.sh                 # Prepare local Spark or provision AWS
│   ├── destroy.sh
│   ├── local.py                 # Local Spark, Iceberg and SQLite execution
│   ├── runtime.py               # Glue and Athena execution functions
│   └── lf_utils.py              # Lake Formation permissions
├── images/                      # Data Lakehouse architecture diagram
└── tests/                       # Data, SQL and pipeline tests
```

## Provision the AWS architecture

The setup script uses Terraform to provision the private RDS MySQL instance, network, S3 buckets, IAM roles, AWS Glue jobs and Athena workgroups. It also configures the Glue Data Catalog and Lake Formation permissions, uploads the source data and initializes the MySQL database.

Use Terraform 1.5 or newer, Python with boto3, awswrangler, pandas and matplotlib, and an AWS identity with provisioning and Lake Formation administrator permissions. This setup creates its own infrastructure. A training lab with pre-created roles and databases may restrict these operations. The optional `--bootstrap-lf-admin` flag changes account-wide permissions and requires separate authorization. To deploy with an existing administrator, run

```bash
./scripts/setup.sh --aws
```

Open [`retail_lakehouse.ipynb`](retail_lakehouse.ipynb) from the repository root and execute the cells in order on a fresh deployment. The notebook loads the generated configuration, runs the AWS Glue jobs, queries Athena and creates the business objects.

AWS resources incur charges. The `scripts/destroy.sh` script permanently removes the deployed resources and stored data.
