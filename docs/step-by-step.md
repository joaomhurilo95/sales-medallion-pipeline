# Step by step: following real orders through the pipeline

This page follows a few orders from the original file to the final table. The rows come from the sample files in
`input_data/` (fictional data, batch `2026-12-20`), and the tables show what the pipeline produced.
Only the most relevant columns are shown.

| | Orders | What changed |
|---|---:|---|
| Received (raw) | 101 | 80 in a CSV file and 21 in a JSON file |
| Bronze | 101 | nothing: stored as received |
| Silver | 100 | 1 duplicate removed, 11 orders marked as invalid |
| Gold | 89 | the 11 invalid orders stay out |
| Published | 89 | same rows, totals verified |

---

## The starting point: raw files

Orders arrive from two systems. The online store sends a CSV file:

| order_id | order_date | customer_id | product_name | quantity | unit_price | discount_pct | status |
|---|---|---|---|---|---|---|---|
| ORD-20005 | 2026-09-09 | C0019 | Coffee Beans 1kg | 1 | 89.90 | 0 | returned |
| ORD-20008 | 2026-09-27 | C0017 | Coffee Beans 1kg | 3 | **R$ 89,90** | 0.15 | cancelled |
| ORD-20010 | **10/11/2026** | C0036 | Running Shoes | 3 | 549.99 | 0.05 | delivered |
| ORD-20028 | 2026-12-06 | C0028 | Notebook Pro 14 | 5 | 6499.90 | **10%** | shipped |
| ORD-20063 | 2026-10-23 | C0039 | Notebook Pro 14 | 2 | 6499.90 | 0.15 | **shiped** |
| ORD-20072 | 2026-10-12 | C0033 | Standing Desk | **-1** | **R$ 2.899,00** | 0.05 | **DELIVERED** |

The marketplace sends a JSON file, with the columns in another order and one extra column (`partner_ref`).
It also repeats order `ORD-20005`, already present in the CSV.

The customer file has its own problems:

| customer_id | full_name | email | birth_date | city | state |
|---|---|---|---|---|---|
| C0010 | Olivia Rodrigues | olivia.rodrigues10@example.com | 1976-08-09 | Rio de Janeiro | RJ |
| C0010 | Olivia Rodrigues | olivia.rodrigues10@example.com | 1976-08-09 | **Santos** | RJ |
| C0017 | Felipe Almeida | felipe.almeida17@example.com | **2031-02-30** | Campinas | SP |
| C0028 | **BRUNO PEREIRA** (extra spaces) | bruno.pereira28@example.com | 2000-08-12 | Campinas | SP |
| C0036 | Paulo Nascimento | **paulo.nascimento36example.com** | 1998-10-14 | Belo Horizonte | **mg** |

---

## Step 1: raw → bronze

**Airflow DAG:** `sales_01_raw_to_bronze`

**What it does**
1. Checks each file against its data contract, the agreed list of columns and formats (`app/contracts/orders.yaml`).
2. Combines the CSV and the JSON into one table, matching columns by name. The extra `partner_ref` is ignored.
3. Adds control columns: which file each row came from, and when it was loaded.

**The values are not changed.** The wrong price and the wrong date are still there, on purpose: bronze is the
proof of what was received.

| order_id | order_date | unit_price | discount_pct | status | _source_file |
|---|---|---|---|---|---|
| ORD-20005 | 2026-09-09 | 89.90 | 0 | returned | orders_2026-12-20.csv |
| ORD-20005 | 2026-09-09 | 89.90 | 0 | returned | orders_2026-12-20_marketplace.json |
| ORD-20008 | 2026-09-27 | R$ 89,90 | 0.15 | cancelled | orders_2026-12-20.csv |
| ORD-20010 | 10/11/2026 | 549.99 | 0.05 | delivered | orders_2026-12-20.csv |
| ORD-20028 | 2026-12-06 | 6499.90 | 10% | shipped | orders_2026-12-20.csv |
| ORD-20063 | 2026-10-23 | 6499.90 | 0.15 | shiped | orders_2026-12-20.csv |

**If a file breaks the contract,** it goes to quarantine with the reason and never reaches bronze. For example,
an orders file sent without the price column is rejected with:

```
missing required columns: unit_price
```

---

## Step 2: bronze → silver

**Airflow DAG:** `sales_02_bronze_to_silver`

**What it does**
1. Converts text into real dates, numbers and true/false values.
2. Standardizes spelling: names, states, statuses, payment methods.
3. Keeps one row per order and per customer, always the most recent.
4. Marks each row as valid or invalid, with the reason.

| order_id | order_date | unit_price | discount_rate | order_status | What was fixed |
|---|---|---:|---:|---|---|
| ORD-20005 | 2026-09-09 | 89.90 | 0.00 | returned | two copies became one |
| ORD-20008 | 2026-09-27 | **89.90** | 0.15 | cancelled | price in Brazilian format |
| ORD-20010 | **2026-11-10** | 549.99 | 0.05 | delivered | date in day/month/year |
| ORD-20028 | 2026-12-06 | 6499.90 | **0.10** | shipped | discount written as a percentage |
| ORD-20063 | 2026-10-23 | 6499.90 | 0.15 | **shipped** | misspelled status |

**Rows with errors are kept in silver, but do not move on:**

| order_id | quantity received | _is_valid | _dq_errors |
|---|---|---|---|
| ORD-20072 | -1 | false | quantity must be a positive integer |
| ORD-20024 | two | false | quantity must be a positive integer |
| ORD-20056 | 1 | false | discount must be between 0 and 1 (or 0% to 100%) |

`ORD-20056` came with a discount of `1.5`, which would mean 150%.

**Smaller problems become warnings,** and the row is still used:

| customer_id | full_name | city | state_code | birth_date | _dq_warnings |
|---|---|---|---|---|---|
| C0010 | Olivia Rodrigues | **Santos** | RJ | 1976-08-09 | none: the latest address was kept |
| C0017 | Felipe Almeida | Campinas | SP | *(empty)* | birth_date is not a valid date |
| C0036 | Paulo Nascimento | Belo Horizonte | **MG** | 1998-10-14 | email is not a valid address |

---

## Step 3: silver → gold

**Airflow DAG:** `sales_03_silver_to_gold`

**What it does**
1. Takes only the valid orders and adds the customer's details.
2. Calculates gross, discount and net amounts.
3. Decides what counts as revenue: orders in processing, shipped or delivered. Cancelled and returned do not count.

**Table 1: `fact_orders`, one row per order** (amounts in R$)

| order_id | customer_name | quantity | unit_price | gross_amount | discount_amount | net_amount | order_status | counts_as_revenue |
|---|---|---:|---:|---:|---:|---:|---|---|
| ORD-20005 | Diego Costa | 1 | 89.90 | 89.90 | 0.00 | 89.90 | returned | no |
| ORD-20008 | Felipe Almeida | 3 | 89.90 | 269.70 | 40.46 | 229.24 | cancelled | no |
| ORD-20010 | Paulo Nascimento | 3 | 549.99 | 1,649.97 | 82.50 | 1,567.47 | delivered | **yes** |
| ORD-20028 | Bruno Pereira | 5 | 6,499.90 | 32,499.50 | 3,249.95 | 29,249.55 | shipped | **yes** |
| ORD-20063 | Bruno Araújo | 2 | 6,499.90 | 12,999.80 | 1,949.97 | 11,049.83 | shipped | **yes** |
| ORD-20075 | *(unknown)* | 1 | 2,899.00 | 2,899.00 | 289.90 | 2,609.10 | shipped | **yes** |

`ORD-20075` belongs to customer `C9999`, who is not in the customer file. The sale is real, so it is kept and
marked with `has_known_customer = false`.

**Table 2: `customer_sales_summary`, one row per customer**

| customer_name | total_orders | total_units | total_net_revenue | average_ticket | most_purchased_product |
|---|---:|---:|---:|---:|---|
| Samuel Pereira | 2 | 7 | 34,837.70 | 17,418.85 | Notebook Pro 14 |
| Bruno Pereira | 2 | 7 | 29,429.35 | 14,714.68 | Notebook Pro 14 |
| Paulo Lima | 2 | 7 | 19,494.80 | 9,747.40 | Office Chair |

**The two tables agree.** Revenue is 170,764.38 in the orders table and 168,155.28 in the customer summary. The
difference, 2,609.10, is exactly `ORD-20075`, the order without a known customer.

---

## Step 4: gold → serving

**Airflow DAG:** `sales_04_gold_to_serving`

**What it does**
1. Saves in the lake an exact copy of what will be published, called the mirror.
2. Loads a new version into PostgreSQL, next to the one users are reading.
3. Compares both sides. Only if they match, users are switched to the new version.

| Table | Rows in the mirror | Rows loaded | Total in the mirror | Total loaded | Result |
|---|---:|---:|---:|---:|---|
| sales_orders | 89 | 89 | 281,537.88 | 281,537.88 | published |
| customer_sales_summary | 28 | 28 | 168,155.28 | 168,155.28 | published |

The total of `sales_orders` is higher than the revenue because it adds up every valid order, including the
cancelled and returned ones.

If the numbers did not match, the step would fail and users would stay on the previous version.

---

## See it yourself

After running the pipeline (see the [README](../README.md#try-it)):

```bash
docker compose exec postgres psql -U pipeline -d serving -c "SELECT order_id, customer_name, net_amount, order_status FROM serving.sales_orders WHERE order_id IN ('ORD-20010', 'ORD-20028', 'ORD-20063');"
docker compose exec postgres psql -U pipeline -d serving -c "SELECT * FROM serving.publication_log ORDER BY published_at DESC LIMIT 2;"
```

The full list of problems planted in the sample files is in [data-issues.md](data-issues.md).
