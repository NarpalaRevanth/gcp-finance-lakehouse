# Phase 1 Data Contract: Finance & Revenue Reconciliation Lakehouse

- **Contract Version:** `1.0.0`
- **Owner:** Data Engineering (Cymbal Finance Lakehouse)
- **Producers:** Store POS Billing, Payment Gateways (Razorpay/Stripe/Paytm), Finance ERP
- **Consumers:** `silver_*` Iceberg Lakehouse tables, `gold_*` BigQuery marts, Data Studio dashboards
- **Cadence:** Daily batch (runs at 02:00 AM IST for previous day's files)
- **Freshness SLA:** Gold reporting marts refreshed by **06:00 AM IST** daily
- **Lookback Window:** **3 days** (`event_date` relative to `ingest_date`) for automatic late-arrival merges
- **Timezone Standard:** All timestamps stored in **UTC**; derived business dates (`*_date`) computed in **`Asia/Kolkata` (IST)**
- **Schema Evolution Policy:**
  - *Additive changes* (new nullable column): Allowed with warning log and Slack alert.
  - *Breaking changes* (renamed/dropped column, type change, new non-null requirement): **Blocked** at ingestion boundary; batch halted until contract version is updated.

---

## 1. Datasets & Schemas

All raw Bronze files land in Cloud Storage as immutable CSV/JSON partitioned by ingestion date:
`gs://<BUCKET>/raw/<dataset>/ingest_date=YYYY-MM-DD/`

Money columns are read as `STRING` in Bronze (to catch formatting errors safely) and strictly cast to `NUMERIC(18, 2)` (BigQuery) / `DecimalType(18, 2)` (PySpark) in Silver.

### 1.1 `invoices_raw` -> `silver_invoices`
- **Grain:** One row per unique invoice (after deduplication on latest `updated_at`).
- **Primary Key:** `invoice_id`
- **Silver Partition / Cluster:** Partition by `invoice_date`; cluster by `region`, `payment_method`.

| Column | Bronze Type | Silver Type | Nullable | Rule / Example |
| :--- | :--- | :--- | :--- | :--- |
| `invoice_id` | STRING | STRING | NO | Primary key (e.g., `INV-20261220-00142`) |
| `store_id` | STRING | STRING | NO | Store code (e.g., `HYD-01`) |
| `region` | STRING | STRING | NO | Allowed: `NORTH`, `SOUTH`, `EAST`, `WEST` |
| `customer_id` | STRING | STRING | YES | Null allowed for anonymous cash walk-ins |
| `invoice_timestamp` | STRING | TIMESTAMP | NO | Event time in UTC |
| `invoice_date` | *(derived)* | DATE | NO | Business date in IST derived from `invoice_timestamp` |
| `gross_amount` | STRING | NUMERIC(18,2) | NO | `>= 0` (pre-discount, pre-tax amount) |
| `discount_amount` | STRING | NUMERIC(18,2) | NO | Default `0.00`; must satisfy `0 <= discount <= gross` |
| `tax_amount` | STRING | NUMERIC(18,2) | NO | `>= 0` |
| `net_amount` | STRING | NUMERIC(18,2) | NO | Must equal `gross - discount + tax` (tolerance `0.01`) |
| `currency_code` | STRING | STRING | NO | Allowed: `INR`, `USD`, `EUR` |
| `payment_method` | STRING | STRING | NO | Allowed: `UPI`, `CARD`, `NETBANKING`, `CASH` |
| `status` | STRING | STRING | NO | Allowed: `PAID`, `VOIDED`, `PENDING` |
| `updated_at` | STRING | TIMESTAMP | NO | Source change time (UTC); used for dedup & high watermark |
| `ingest_date` | *(metadata)* | DATE | NO | Extracted from GCS folder prefix |
| `is_late_arrival` | *(derived)* | BOOL | NO | `true` when `invoice_date < ingest_date - 1` (within 3-day window) |

### 1.2 `payments_raw` -> `silver_payments`
- **Grain:** One row per gateway settlement attempt.
- **Primary Key:** `settlement_id` | **Foreign Key:** `invoice_id` -> `silver_invoices.invoice_id`
- **Silver Partition / Cluster:** Partition by `settlement_date`; cluster by `gateway_name`, `settlement_status`.

| Column | Bronze Type | Silver Type | Nullable | Rule / Example |
| :--- | :--- | :--- | :--- | :--- |
| `settlement_id` | STRING | STRING | NO | Primary key (e.g., `SET-20261221-99011`) |
| `invoice_id` | STRING | STRING | NO | References `silver_invoices.invoice_id` |
| `gateway_name` | STRING | STRING | NO | Allowed: `RAZORPAY`, `STRIPE`, `PAYTM`, `CASH_DESK` |
| `payment_method` | STRING | STRING | NO | Allowed: `UPI`, `CARD`, `NETBANKING`, `CASH` |
| `settlement_timestamp` | STRING | TIMESTAMP | NO | Settlement event time in UTC |
| `settlement_date` | *(derived)* | DATE | NO | Business date in IST derived from `settlement_timestamp` |
| `settled_amount` | STRING | NUMERIC(18,2) | NO | `>= 0`; must be `> 0` when `settlement_status = 'SETTLED'` |
| `gateway_fee` | STRING | NUMERIC(18,2) | NO | Default `0.00`; `0 <= gateway_fee < settled_amount` (when settled) |
| `net_payout_amount` | *(derived)* | NUMERIC(18,2) | NO | Computed as `settled_amount - gateway_fee` |
| `currency_code` | STRING | STRING | NO | Allowed: `INR`, `USD`, `EUR` |
| `settlement_status` | STRING | STRING | NO | Allowed: `SETTLED`, `FAILED`, `PENDING` |
| `updated_at` | STRING | TIMESTAMP | NO | Source change time (UTC) |
| `ingest_date` | *(metadata)* | DATE | NO | Extracted from GCS folder prefix |

### 1.3 `gl_adjustments_raw` -> `silver_gl_adjustments`
- **Grain:** One row per refund, chargeback, void, or manual General Ledger adjustment.
- **Primary Key:** `adjustment_id` | **Foreign Key:** `invoice_id` (nullable only for `MANUAL_GL`)
- **Silver Partition / Cluster:** Partition by `adjustment_date`; cluster by `adjustment_type`.

| Column | Bronze Type | Silver Type | Nullable | Rule / Example |
| :--- | :--- | :--- | :--- | :--- |
| `adjustment_id` | STRING | STRING | NO | Primary key (e.g., `ADJ-20261222-00412`) |
| `invoice_id` | STRING | STRING | YES | **Required** unless `adjustment_type = 'MANUAL_GL'` |
| `adjustment_type` | STRING | STRING | NO | Allowed: `REFUND`, `CHARGEBACK`, `CREDIT_NOTE`, `VOID`, `MANUAL_GL` |
| `direction` | STRING | STRING | NO | Allowed: `DEBIT` (reduces revenue), `CREDIT` (adds revenue) |
| `adjustment_timestamp` | STRING | TIMESTAMP | NO | Event time in UTC |
| `adjustment_date` | *(derived)* | DATE | NO | Business date in IST derived from `adjustment_timestamp` |
| `adjustment_amount` | STRING | NUMERIC(18,2) | NO | Always positive magnitude (`> 0`); sign comes from `direction` |
| `currency_code` | STRING | STRING | NO | Allowed: `INR`, `USD`, `EUR` |
| `reason_code` | STRING | STRING | YES | e.g., `DAMAGED_ITEM`, `DUPLICATE_CHARGE`, `FRAUD_DISPUTE` |
| `is_hard_delete_flag` | STRING | BOOL | NO | Default `false`; marks upstream hard-deleted/voided invoices |
| `updated_at` | STRING | TIMESTAMP | NO | Source change time (UTC) |
| `ingest_date` | *(metadata)* | DATE | NO | Extracted from GCS folder prefix |

### 1.4 Reference Table: `fx_rates` (Small Broadcast Lookup)
- **Primary Key:** `(currency_code, effective_date)`
- **Columns:** `currency_code` (STRING), `effective_date` (DATE), `rate_to_inr` (NUMERIC(12, 6), `> 0`; `INR` is always `1.000000`).
- **Usage:** Broadcast-joined in PySpark (`F.broadcast()`) to populate `*_inr` columns on all Silver tables.

---

## 2. Parsing Rules (PySpark Bronze -> Typed Struct)

Read all raw files in **`PERMISSIVE`** mode with `_corrupt_record` enabled so one malformed line never crashes the entire batch.

| Field Category | Parsing Rule |
| :--- | :--- |
| **Strings & Enums** | Trim leading/trailing whitespace; uppercase codes (`currency_code`, `region`, `status`, `payment_method`). |
| **Null Tokens** | Convert `""`, `" "`, `"NULL"`, `"null"`, `"N/A"`, `"None"`, `"-"` to true SQL/Spark `NULL`. |
| **Money Amounts** | Strip commas and currency symbols (`₹`, `$`, `€`, spaces) before casting to `Decimal(18,2)`. Unparseable text (e.g., `"abc"`) becomes `NULL` and routes to DLQ. |
| **Timestamps** | Try strict ISO-8601 (`yyyy-MM-dd'T'HH:mm:ssX`) first, then fallback `dd/MM/yyyy HH:mm:ss` (assumed IST -> converted to UTC). If both fail -> DLQ. |
| **Booleans** | Map `"true"/"1"/"yes"/"y"` -> `true`; `"false"/"0"/"no"/"n"` -> `false`; anything else -> DLQ. |

---

## 3. Row-Level Validation & Dead Letter Queue (DLQ) Rules

Failed rows are **never silently dropped** and **never allowed into Silver**. They are written to:
`gs://<BUCKET>/quarantine/<dataset>/ingest_date=YYYY-MM-DD/`

### 3.1 DLQ Quarantine Envelope Columns
Every quarantined row keeps:
1. `raw_payload` — exact unmodified source record
2. `dataset_name` — `invoices_raw`, `payments_raw`, or `gl_adjustments_raw`
3. `error_code` — machine-readable code from the table below
4. `error_reason` — plain-English explanation (lists all failing rules if multiple)
5. `source_file` — exact GCS object path (`input_file_name()`)
6. `quarantined_at` — UTC processing timestamp

### 3.2 Error Codes & Routing Rules

| Error Code | Condition | Action |
| :--- | :--- | :--- |
| `ERR_CORRUPT_RECORD` | Unparseable JSON / wrong column count in CSV | Quarantine (DLQ) |
| `ERR_NULL_PK` | `invoice_id`, `settlement_id`, or `adjustment_id` is NULL | Quarantine (DLQ) |
| `ERR_INVALID_CURRENCY` | `currency_code` not in `('INR', 'USD', 'EUR')` | Quarantine (DLQ) |
| `ERR_INVALID_ENUM` | `region`, `payment_method`, `status`, or `adjustment_type` outside allowed list | Quarantine (DLQ) |
| `ERR_BAD_TIMESTAMP` | Event timestamp or `updated_at` cannot be parsed | Quarantine (DLQ) |
| `ERR_FUTURE_DATE` | Event date is more than 1 day ahead of `ingest_date` (clock/DD-MM swap bug) | Quarantine (DLQ) |
| `ERR_NEGATIVE_AMOUNT` | Negative invoice/settlement/fee or `adjustment_amount <= 0` | Quarantine (DLQ) |
| `ERR_MATH_MISMATCH` | Invoice `abs(net - (gross - discount + tax)) > 0.01` or `discount > gross` | Quarantine (DLQ) |
| `ERR_FEE_EXCEEDS_AMOUNT` | Settled payment has `gateway_fee >= settled_amount` | Quarantine (DLQ) |
| `ERR_MISSING_ADJ_INVOICE` | `gl_adjustments_raw` has NULL `invoice_id` when `adjustment_type != 'MANUAL_GL'` | Quarantine (DLQ) |
| `ERR_MISSING_FX_RATE` | No matching FX rate found for `(currency_code, event_date)` | Quarantine (DLQ) |
| `ERR_BEYOND_LOOKBACK` | Event date is more than **3 days** older than `ingest_date` | Route to `quarantine/late_review/` (manual backfill review) |

> **Deduplication Policy (Not a DLQ error):** Duplicate primary keys within the same batch are resolved using `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY updated_at DESC, ingest_date DESC) = 1`. The dropped duplicate count is logged as a pipeline metric.

---

## 4. Table-Level Data Quality (DQ) Checks (BigQuery Gate Before Gold/BI)

Run immediately after the Silver load and Gold `MERGE`. **`FAIL`** blocks dashboard publishing and marks the Airflow DAG red; **`WARN`** logs an alert without blocking.

| # | Check Name | Target Table | Rule / Threshold | Severity |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **Primary Key Uniqueness** | All `silver_*` tables | `COUNT(*) - COUNT(DISTINCT <pk>) = 0` | `FAIL` |
| 2 | **Non-Null Keys & Dates** | All `silver_*` tables | `0` rows with NULL primary key or event date | `FAIL` |
| 3 | **DLQ Circuit Breaker** | All raw batches | `quarantined_rows / total_raw_rows <= 0.05` (5% max) | `FAIL` |
| 4 | **Empty Load Guard** | All `silver_*` daily slices | Daily row count `> 0` | `FAIL` |
| 5 | **Volume Anomaly Check** | `silver_invoices` | Daily rows within `+/- 30%` of trailing 7-day average (once 7+ days exist) | `WARN` |
| 6 | **Reconciliation Balance** | `fact_payment_reconciliation` | `abs(SUM(invoice_net_inr) - (SUM(matched_settled_inr) + SUM(unsettled_variance_inr))) <= 1.00` | `FAIL` |
| 7 | **Orphan Payment Check** | `silver_payments` | Payments with no matching `invoice_id` in `silver_invoices` after 3-day window | `WARN` (flagged as `ORPHAN_PAYMENT`) |
| 8 | **Freshness SLA** | `mart_monthly_pnl` | `MAX(ingest_date) = run_date` before 06:00 AM IST | `FAIL` |

---

## 5. Reconciliation Status Definitions (`fact_payment_reconciliation`)
- **`MATCHED`:** Invoice exists, payment `SETTLED`, and `abs(invoice_net_inr - settled_inr) <= 1.00`.
- **`PARTIAL_PAYMENT` / `AMOUNT_MISMATCH`:** Both exist, but difference exceeds `1.00` INR.
- **`MISSING_SETTLEMENT`:** Invoice is `PAID`, but no `SETTLED` payment found yet (expected within 1–2 days; escalated after day 3).
- **`VOIDED_OR_REFUNDED`:** Linked to a `gl_adjustments` `VOID` (`is_hard_delete_flag = true`), `REFUND`, or `CHARGEBACK`.
- **`ORPHAN_PAYMENT`:** Payment settled with no matching invoice in `silver_invoices`.
