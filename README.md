# Sales Medallion Pipeline

**Turns messy sales files into verified, business-ready numbers, one controlled step at a time.**

## What it is

Sales data usually arrives from several systems, in different formats, with duplicates, typing errors and
missing values. Reports built directly on it cannot be trusted. This project receives those files, checks them,
cleans them, calculates the business metrics and publishes the result only after the totals are verified.

![How the pipeline works](docs/media/pipeline-overview.png)

▶ **[Watch the video overview](docs/media/pipeline-video.mp4)** (1 min 17 s, narrated)

🧪 **[How to test it, in one image](docs/media/how-to-test.png)**

> Personal portfolio project. All customers and orders are fictional.

## What it has today

| Business need | How the pipeline answers it |
|---|---|
| **Trust the numbers** | Row counts and total values are compared before every publication. If they differ, nothing changes for users. |
| **Know what went wrong** | Bad files and bad rows are set aside with a written reason, so the source team can fix them. |
| **No interruptions** | Users move to the new version in a single switch. They never see half-loaded data. |
| **Quick recovery** | Each step runs on its own. A problem is fixed and re-run where it happened, without starting over. |

In the sample data, 101 orders are received, 1 duplicate is removed, 11 are held back because of errors and
**89 valid orders** are published, together with a sales summary for 28 customers.

| Input | Output |
|---|---|
| [input_data](input_data): 101 orders and the customers, with mistakes | [output_data/sales_orders.csv](output_data/sales_orders.csv): 89 valid orders |
| | [output_data/customer_sales_summary.csv](output_data/customer_sales_summary.csv): 28 customers |
| | [output_data/rejected_orders.csv](output_data/rejected_orders.csv): 11 orders and the reasons |

## How it works

### The infrastructure

| Component | Role in the project | Why it was chosen |
|---|---|---|
| **Apache Airflow** | The conductor: runs the steps in order, retries failures and keeps the history | Widely used to run and monitor data pipelines |
| **Apache Spark** | The engine: reads, cleans and combines the data | The same code can grow from a laptop to a cluster |
| **Delta Lake** | The storage: keeps every stage of the data, from original to final | Updates are all-or-nothing, so a failed run does not leave a broken table |
| **PostgreSQL** | The storefront: the database that reports and applications read | Simple, reliable and easy to connect to |
| **Docker** | The packaging: brings everything up with one command | Runs the same way on any computer |

Everything runs on a single computer. The [technical notes](docs/technical-notes.md#from-local-to-production)
show what each piece would become in a cloud environment.

### The four steps

| Step | What happens | Result |
|---|---|---|
| **1. Receive** (raw → bronze) | Files are checked against an agreed format and stored exactly as sent | A faithful copy of the source |
| **2. Clean** (bronze → silver) | Dates, prices and names are standardized; duplicates are removed; errors are labelled | One reliable version of each record |
| **3. Calculate** (silver → gold) | Orders are joined with customers and revenue is calculated | Metrics ready for the business |
| **4. Publish** (gold → serving) | Totals are verified and the new version goes live | Data available to users |

![The four steps in Airflow](docs/media/airflow-dags.png)

📄 **[See it step by step, with real tables from each stage](docs/step-by-step.md)**

## How to use it

You need Docker Desktop, with about 4 GB of free memory. If Docker asks for permission to share the folder, accept it.

```bash
cp .env.example .env            # demo credentials, for local use only
docker compose up -d --build    # starts Airflow and PostgreSQL
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt    # password for the user "admin"
```

1. Open http://localhost:8080 and sign in as `admin`.
2. Press ▶ on **`sales_01_raw_to_bronze`** and confirm the date. The other three steps start on their own.
   To run a single step, turn off **`run_next_dag`** in the same form.
3. After about two minutes, open the **`output_data`** folder. It has the published tables, and the orders that were
   held back with the reasons. The copies already in the repository are from the same input, so they should match.

To query the database directly:

```bash
docker compose exec postgres psql -U pipeline -d serving -c "SELECT * FROM serving.customer_sales_summary LIMIT 5;"
```

### Learn more

- [Step by step](docs/step-by-step.md): the same orders followed from the original file to the final table
- [Technical notes](docs/technical-notes.md): design decisions, repository layout, tests and path to production
- [Data issues](docs/data-issues.md): the 19 problems planted in the sample files and where each one is handled

## Status

Finished. Published as a portfolio project.

### How this project was built

Architecture, data contract design and review by João Mhurilo; implementation pair-programmed with an AI
assistant (Claude) under that direction.
