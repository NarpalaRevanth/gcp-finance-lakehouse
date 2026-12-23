"""Deterministic Bronze finance data generator aligned with docs/data_contract.md.

Generates 8 daily batches (2026-12-15..2026-12-22) under local_data/raw/:
- invoices_raw/ingest_date=YYYY-MM-DD/invoices.csv
- payments_raw/ingest_date=YYYY-MM-DD/payments.jsonl
- gl_adjustments_raw/ingest_date=YYYY-MM-DD/gl_adjustments.csv
- fx_rates/fx_rates.csv (deliberately omits EUR on 2026-12-21 to test ERR_MISSING_FX_RATE)

Batch 2026-12-22 injects all 12 DLQ error codes while staying below the 5% circuit breaker.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

random.seed(42)

IST = timezone(timedelta(hours=5, minutes=30))
UTC = timezone.utc
OUT_ROOT = Path("local_data/raw")

INGEST_DATES = [date(2026, 12, d) for d in range(15, 23)]  # 2026-12-15..2026-12-22
TEST_DAY = date(2026, 12, 22)  # business_date = 2026-12-21

STORES = [
    ("HYD-01", "SOUTH"),
    ("BLR-02", "SOUTH"),
    ("DEL-01", "NORTH"),
    ("MUM-03", "WEST"),
    ("KOL-01", "EAST"),
]
PAYMENT_METHODS = ["UPI", "CARD", "NETBANKING", "CASH"]
GATEWAY_MAP = {
    "UPI": ["RAZORPAY", "PAYTM"],
    "CARD": ["RAZORPAY", "STRIPE"],
    "NETBANKING": ["RAZORPAY"],
    "CASH": ["CASH_DESK"],
}
REASON_CODES = ["DAMAGED_ITEM", "DUPLICATE_CHARGE", "FRAUD_DISPUTE", "CUSTOMER_CANCEL", "MANUAL_RECLASS"]
NULL_TOKENS = ["", "N/A", "null", "-"]
BOOL_TRUE = ["true", "1", "yes"]
BOOL_FALSE = ["false", "0", "no"]

INVOICE_HEADERS = [
    "invoice_id", "store_id", "region", "customer_id", "invoice_timestamp",
    "gross_amount", "discount_amount", "tax_amount", "net_amount",
    "currency_code", "payment_method", "status", "updated_at",
]
ADJUSTMENT_HEADERS = [
    "adjustment_id", "invoice_id", "adjustment_type", "direction",
    "adjustment_timestamp", "adjustment_amount", "currency_code",
    "reason_code", "is_hard_delete_flag", "updated_at",
]


def q2(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def q6(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)


def fmt_money(val: Decimal, currency: str, messy: bool) -> str:
    if not messy:
        return f"{val:.2f}"
    sym = {"INR": "₹", "USD": "$", "EUR": "€"}.get(currency, "")
    style = random.choice(["plain", "comma", "symbol", "spaces"])
    if style == "comma":
        return f"{val:,.2f}"
    if style == "symbol":
        return f"{sym}{val:,.2f}"
    if style == "spaces":
        return f" {sym} {val:.2f} "
    return f"{val:.2f}"


def fmt_code(code: str, messy: bool) -> str:
    if not messy:
        return code
    return random.choice([code, f" {code.lower()} ", code.lower(), f" {code}"])


def random_ist_dt(biz_date: date, edge_hour: bool = False) -> datetime:
    if edge_hour:
        hour = random.choice([0, 23])  # tests IST <-> UTC calendar date crossover
    else:
        hour = random.randint(8, 22)
    return datetime.combine(
        biz_date,
        time(hour, random.randint(0, 59), random.randint(0, 59)),
        tzinfo=IST,
    )


def fmt_ts(ist_dt: datetime, allow_alt: bool) -> str:
    if allow_alt and random.random() < 0.25:
        return ist_dt.strftime("%d/%m/%Y %H:%M:%S")  # fallback IST format
    return ist_dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_amounts(currency: str) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    if currency == "INR":
        gross = q2(Decimal(str(random.uniform(150, 8000))))
    else:
        gross = q2(Decimal(str(random.uniform(25, 250))))
    discount = q2(gross * Decimal(str(random.choice([0.0, 0.05, 0.10, 0.15]))))
    taxable = gross - discount
    tax = q2(taxable * Decimal("0.18"))
    net = q2(taxable + tax)
    return gross, discount, tax, net


def write_fx_rates() -> int:
    fx_dir = OUT_ROOT / "fx_rates"
    fx_dir.mkdir(parents=True, exist_ok=True)
    path = fx_dir / "fx_rates.csv"
    rows = 0
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["currency_code", "effective_date", "rate_to_inr"])
        for offset in range(14):  # 2026-12-10..2026-12-23
            eff_date = date(2026, 12, 10) + timedelta(days=offset)
            writer.writerow(["INR", eff_date.isoformat(), f"{Decimal('1.000000'):.6f}"])
            rows += 1
            usd_rate = q6(Decimal("84.50") + Decimal(str(round(random.uniform(0.0, 0.7), 4))))
            writer.writerow(["USD", eff_date.isoformat(), f"{usd_rate:.6f}"])
            rows += 1
            # Intentionally omit EUR on 2026-12-21 to trigger ERR_MISSING_FX_RATE
            if eff_date != date(2026, 12, 21):
                eur_rate = q6(Decimal("90.80") + Decimal(str(round(random.uniform(0.0, 0.8), 4))))
                writer.writerow(["EUR", eff_date.isoformat(), f"{eur_rate:.6f}"])
                rows += 1
    return rows


def generate_batch(ingest_date: date) -> dict[str, int]:
    biz_date = ingest_date - timedelta(days=1)
    is_test_day = ingest_date == TEST_DAY
    tag = ingest_date.strftime("%Y%m%d")

    inv_dir = OUT_ROOT / "invoices_raw" / f"ingest_date={ingest_date.isoformat()}"
    pay_dir = OUT_ROOT / "payments_raw" / f"ingest_date={ingest_date.isoformat()}"
    adj_dir = OUT_ROOT / "gl_adjustments_raw" / f"ingest_date={ingest_date.isoformat()}"
    for d in (inv_dir, pay_dir, adj_dir):
        d.mkdir(parents=True, exist_ok=True)

    # 1. Build valid invoices
    valid_invoices: list[dict] = []
    inv_rows: list[list[str]] = []

    def add_valid_invoice(idx: int, ev_date: date, force_status: str | None = None) -> dict:
        store_id, region = random.choice(STORES)
        # Skip EUR on 2026-12-21 for valid rows so only injected rows hit ERR_MISSING_FX_RATE
        if ev_date == date(2026, 12, 21):
            currency = random.choice(["INR", "INR", "INR", "INR", "USD"])
        else:
            currency = random.choice(["INR", "INR", "INR", "USD", "EUR"])
        method = random.choice(PAYMENT_METHODS)
        status = force_status or random.choices(["PAID", "PENDING", "VOIDED"], weights=[92, 5, 3])[0]
        gross, discount, tax, net = make_amounts(currency)
        ev_dt = random_ist_dt(ev_date, edge_hour=(idx % 20 == 0))
        upd_dt = ev_dt + timedelta(minutes=random.randint(1, 20))
        cust = random.choice(NULL_TOKENS) if random.random() < 0.10 else f"CUST-{random.randint(1000, 9999)}"
        inv_id = f"INV-{ev_date.strftime('%Y%m%d')}-{idx:05d}"
        messy = random.random() < 0.25

        inv_rows.append([
            inv_id, store_id, fmt_code(region, messy), cust,
            fmt_ts(ev_dt, allow_alt=True),
            fmt_money(gross, currency, messy),
            fmt_money(discount, currency, messy),
            fmt_money(tax, currency, messy),
            fmt_money(net, currency, messy),
            fmt_code(currency, messy),
            fmt_code(method, messy),
            fmt_code(status, messy),
            fmt_ts(upd_dt, allow_alt=False),
        ])
        rec = {
            "invoice_id": inv_id, "biz_date": ev_date, "currency": currency,
            "method": method, "status": status, "net": net,
            "ev_dt": ev_dt, "upd_dt": upd_dt,
        }
        valid_invoices.append(rec)
        return rec

    for i in range(1, 351):
        add_valid_invoice(i, biz_date)

    # Valid late arrivals inside 3-day lookback window (2 and 3 days old on TEST_DAY)
    if is_test_day:
        for i in range(1, 6):
            add_valid_invoice(900 + i, ingest_date - timedelta(days=2), force_status="PAID")
            add_valid_invoice(910 + i, ingest_date - timedelta(days=3), force_status="PAID")

    # Valid duplicate retries (same invoice_id, older PENDING row + newer PAID row)
    paid_pool = [r for r in valid_invoices if r["status"] == "PAID" and r["biz_date"] == biz_date]
    dup_inv_count = 5 if is_test_day else 2
    for r in paid_pool[:dup_inv_count]:
        older_upd = r["ev_dt"] - timedelta(minutes=0)  # strictly earlier than r["upd_dt"]
        inv_rows.append([
            r["invoice_id"], "HYD-01", "SOUTH", "CUST-1001",
            fmt_ts(r["ev_dt"], allow_alt=False),
            f"{r['net']:.2f}", "0.00", "0.00", f"{r['net']:.2f}",
            r["currency"], r["method"], "PENDING",
            fmt_ts(older_upd, allow_alt=False),
        ])

    # Injected DLQ rows for invoices_raw (12 rows / ~377 total ≈ 3.2%)
    inv_dlq_lines: list[str] = []
    inv_dlq_rows: list[list[str]] = []
    if is_test_day:
        inv_dlq_lines.append("CORRUPT_INV_BAD_COLS,missing_fields_only,123.45,oops")  # ERR_CORRUPT_RECORD
        base_ts = "2026-12-21T06:00:00Z"
        inv_dlq_rows.extend([
            # ERR_NULL_PK
            ["N/A", "HYD-01", "SOUTH", "CUST-1", base_ts, "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "PAID", base_ts],
            # ERR_INVALID_CURRENCY
            [f"INV-DLQ-CUR-{tag}", "HYD-01", "SOUTH", "CUST-2", base_ts, "500.00", "0.00", "90.00", "590.00", "GBP", "CARD", "PAID", base_ts],
            # ERR_INVALID_ENUM (region & status)
            [f"INV-DLQ-REG-{tag}", "HYD-01", "CENTRAL", "CUST-3", base_ts, "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "PAID", base_ts],
            [f"INV-DLQ-STS-{tag}", "HYD-01", "SOUTH", "CUST-4", base_ts, "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "UNKNOWN", base_ts],
            # ERR_BAD_TIMESTAMP
            [f"INV-DLQ-TS-{tag}", "HYD-01", "SOUTH", "CUST-5", "2026-13-45 99:00:00", "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "PAID", base_ts],
            # ERR_FUTURE_DATE (+3 days ahead of 2026-12-22)
            [f"INV-DLQ-FUT-{tag}", "HYD-01", "SOUTH", "CUST-6", "2026-12-25T06:00:00Z", "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "PAID", base_ts],
            # ERR_NEGATIVE_AMOUNT
            [f"INV-DLQ-NEG-{tag}", "HYD-01", "SOUTH", "CUST-7", base_ts, "-500.00", "0.00", "0.00", "-500.00", "INR", "UPI", "PAID", base_ts],
            # ERR_MATH_MISMATCH (net mismatch + discount > gross)
            [f"INV-DLQ-MTH1-{tag}", "HYD-01", "SOUTH", "CUST-8", base_ts, "1000.00", "100.00", "162.00", "1200.00", "INR", "UPI", "PAID", base_ts],
            [f"INV-DLQ-MTH2-{tag}", "HYD-01", "SOUTH", "CUST-9", base_ts, "500.00", "600.00", "0.00", "0.00", "INR", "UPI", "PAID", base_ts],
            # ERR_MISSING_FX_RATE (EUR on 2026-12-21 omitted from fx_rates.csv)
            [f"INV-DLQ-FX-{tag}", "BLR-02", "SOUTH", "CUST-10", base_ts, "100.00", "0.00", "18.00", "118.00", "EUR", "CARD", "PAID", base_ts],
            # ERR_BEYOND_LOOKBACK (6 days older than 2026-12-22)
            [f"INV-DLQ-OLD-{tag}", "HYD-01", "SOUTH", "CUST-11", "2026-12-16T06:00:00Z", "500.00", "0.00", "90.00", "590.00", "INR", "UPI", "PAID", base_ts],
        ])

    random.shuffle(inv_rows)
    inv_path = inv_dir / "invoices.csv"
    with inv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(INVOICE_HEADERS)
        writer.writerows(inv_rows)
        writer.writerows(inv_dlq_rows)
        for line in inv_dlq_lines:
            f.write(line + "\n")

    # 2. Build payments matching PAID invoices (with deliberate reconciliation discrepancies)
    all_paid = [r for r in valid_invoices if r["status"] == "PAID"]
    random.shuffle(all_paid)
    used_ids: set[str] = set()

    def pick_from_paid(n: int, min_net: Decimal = Decimal("0.00")) -> list[dict]:
        chosen = []
        for r in all_paid:
            if r["invoice_id"] not in used_ids and r["net"] >= min_net and r["biz_date"] == biz_date:
                used_ids.add(r["invoice_id"])
                chosen.append(r)
                if len(chosen) == n:
                    break
        return chosen

    missing_settle_ids = {r["invoice_id"] for r in pick_from_paid(5 if is_test_day else 2)}
    partial_invs = {r["invoice_id"]: Decimal("-50.00") for r in pick_from_paid(6 if is_test_day else 2, Decimal("120.00"))}
    overpaid_invs = {r["invoice_id"]: Decimal("25.00") for r in pick_from_paid(2 if is_test_day else 0, Decimal("120.00"))}
    adj_refund_invs = pick_from_paid(6 if is_test_day else 2)
    adj_cb_invs = pick_from_paid(4 if is_test_day else 1)

    pay_lines: list[str] = []
    pay_valid_records: list[dict] = []
    pay_seq = 0
    for inv in all_paid:
        if inv["invoice_id"] in missing_settle_ids:
            continue  # MISSING_SETTLEMENT scenario
        pay_seq += 1
        delta = partial_invs.get(inv["invoice_id"], overpaid_invs.get(inv["invoice_id"], Decimal("0.00")))
        settled = q2(inv["net"] + delta)
        fee_rate = Decimal("0.00") if inv["method"] == "CASH" else Decimal("0.02")
        fee = q2(settled * fee_rate)
        if fee >= settled:
            fee = Decimal("0.00")
        settle_dt = inv["ev_dt"] + timedelta(minutes=random.randint(5, 90))
        upd_dt = settle_dt + timedelta(minutes=random.randint(1, 10))
        gateway = random.choice(GATEWAY_MAP[inv["method"]])
        set_id = f"SET-{tag}-{pay_seq:05d}"
        messy = random.random() < 0.25

        rec = {
            "settlement_id": set_id,
            "invoice_id": inv["invoice_id"],
            "gateway_name": fmt_code(gateway, messy),
            "payment_method": fmt_code(inv["method"], messy),
            "settlement_timestamp": fmt_ts(settle_dt, allow_alt=True),
            "settled_amount": fmt_money(settled, inv["currency"], messy),
            "gateway_fee": fmt_money(fee, inv["currency"], messy),
            "currency_code": fmt_code(inv["currency"], messy),
            "settlement_status": fmt_code("SETTLED", messy),
            "updated_at": fmt_ts(upd_dt, allow_alt=False),
        }
        pay_valid_records.append((rec, settle_dt, inv["currency"], settled))
        pay_lines.append(json.dumps(rec, ensure_ascii=False))

    # Valid duplicate retry payments (older PENDING row for same settlement_id)
    for rec, settle_dt, currency, settled in pay_valid_records[: (4 if is_test_day else 1)]:
        dup = dict(rec)
        dup["settlement_status"] = "PENDING"
        dup["settled_amount"] = f"{settled:.2f}"
        dup["gateway_fee"] = "0.00"
        dup["updated_at"] = fmt_ts(settle_dt, allow_alt=False)
        pay_lines.append(json.dumps(dup, ensure_ascii=False))

    # Orphan payments (settled payment with non-existent invoice_id)
    for i in range(1, (6 if is_test_day else 2)):
        pay_seq += 1
        ev_dt = random_ist_dt(biz_date)
        pay_lines.append(json.dumps({
            "settlement_id": f"SET-ORPH-{tag}-{i:03d}",
            "invoice_id": f"INV-ORPHAN-{tag}-{i:03d}",
            "gateway_name": "RAZORPAY",
            "payment_method": "UPI",
            "settlement_timestamp": fmt_ts(ev_dt, allow_alt=False),
            "settled_amount": "450.00",
            "gateway_fee": "9.00",
            "currency_code": "INR",
            "settlement_status": "SETTLED",
            "updated_at": fmt_ts(ev_dt + timedelta(minutes=5), allow_alt=False),
        }))

    # Injected DLQ rows for payments_raw (10 rows / ~335 total ≈ 3.0%)
    pay_dlq_count = 0
    if is_test_day:
        base_ts = "2026-12-21T06:00:00Z"
        pay_dlq = [
            {"settlement_id": "null", "invoice_id": "INV-X1", "gateway_name": "RAZORPAY", "payment_method": "UPI", "settlement_timestamp": base_ts, "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_NULL_PK
            {"settlement_id": f"SET-DLQ-CUR-{tag}", "invoice_id": "INV-X2", "gateway_name": "STRIPE", "payment_method": "CARD", "settlement_timestamp": base_ts, "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "JPY", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_INVALID_CURRENCY
            {"settlement_id": f"SET-DLQ-ENM-{tag}", "invoice_id": "INV-X3", "gateway_name": "CRYPTO_PAY", "payment_method": "CARD", "settlement_timestamp": base_ts, "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_INVALID_ENUM
            {"settlement_id": f"SET-DLQ-TS-{tag}", "invoice_id": "INV-X4", "gateway_name": "PAYTM", "payment_method": "UPI", "settlement_timestamp": "not-a-timestamp", "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_BAD_TIMESTAMP
            {"settlement_id": f"SET-DLQ-FUT-{tag}", "invoice_id": "INV-X5", "gateway_name": "RAZORPAY", "payment_method": "UPI", "settlement_timestamp": "2026-12-26T06:00:00Z", "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_FUTURE_DATE
            {"settlement_id": f"SET-DLQ-NEG-{tag}", "invoice_id": "INV-X6", "gateway_name": "RAZORPAY", "payment_method": "UPI", "settlement_timestamp": base_ts, "settled_amount": "-250.00", "gateway_fee": "0.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_NEGATIVE_AMOUNT
            {"settlement_id": f"SET-DLQ-FEE-{tag}", "invoice_id": "INV-X7", "gateway_name": "STRIPE", "payment_method": "CARD", "settlement_timestamp": base_ts, "settled_amount": "100.00", "gateway_fee": "120.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_FEE_EXCEEDS_AMOUNT
            {"settlement_id": f"SET-DLQ-FX-{tag}", "invoice_id": "INV-X8", "gateway_name": "STRIPE", "payment_method": "CARD", "settlement_timestamp": base_ts, "settled_amount": "90.00", "gateway_fee": "2.00", "currency_code": "EUR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_MISSING_FX_RATE
            {"settlement_id": f"SET-DLQ-OLD-{tag}", "invoice_id": "INV-X9", "gateway_name": "RAZORPAY", "payment_method": "UPI", "settlement_timestamp": "2026-12-15T06:00:00Z", "settled_amount": "300.00", "gateway_fee": "5.00", "currency_code": "INR", "settlement_status": "SETTLED", "updated_at": base_ts},  # ERR_BEYOND_LOOKBACK
        ]
        pay_lines.append('{"settlement_id": "SET-CORRUPT-001", "settled_amount": 100.00')  # ERR_CORRUPT_RECORD
        for item in pay_dlq:
            pay_lines.append(json.dumps(item, ensure_ascii=False))
        pay_dlq_count = len(pay_dlq) + 1

    random.shuffle(pay_lines)
    pay_path = pay_dir / "payments.jsonl"
    with pay_path.open("w", encoding="utf-8") as f:
        for line in pay_lines:
            f.write(line + "\n")

    # 3. Build GL adjustments (refunds, chargebacks, voids, and manual GL entries)
    adj_rows: list[list[str]] = []
    adj_seq = 0

    def add_adj(inv_id: str, adj_type: str, direction: str, amount: Decimal, currency: str, ev_dt: datetime, hard_del: bool) -> None:
        nonlocal adj_seq
        adj_seq += 1
        upd_dt = ev_dt + timedelta(minutes=15)
        messy = random.random() < 0.25
        flag_str = random.choice(BOOL_TRUE if hard_del else BOOL_FALSE)
        adj_rows.append([
            f"ADJ-{tag}-{adj_seq:05d}",
            inv_id,
            fmt_code(adj_type, messy),
            fmt_code(direction, messy),
            fmt_ts(ev_dt, allow_alt=True),
            fmt_money(amount, currency, messy),
            fmt_code(currency, messy),
            random.choice(REASON_CODES) if random.random() < 0.85 else "",
            flag_str,
            fmt_ts(upd_dt, allow_alt=False),
        ])

    for r in adj_refund_invs:
        add_adj(r["invoice_id"], "REFUND", "DEBIT", r["net"], r["currency"], r["ev_dt"] + timedelta(hours=1), False)
    for r in adj_cb_invs:
        add_adj(r["invoice_id"], "CHARGEBACK", "DEBIT", r["net"], r["currency"], r["ev_dt"] + timedelta(hours=2), False)
    for r in [x for x in valid_invoices if x["status"] == "VOIDED" and x["biz_date"] == biz_date]:
        add_adj(r["invoice_id"], "VOID", "DEBIT", r["net"], r["currency"], r["ev_dt"] + timedelta(minutes=30), True)

    # Pad with valid MANUAL_GL entries (nullable invoice_id allowed ONLY for MANUAL_GL)
    while len(adj_rows) < 240:
        cur = "INR" if biz_date == date(2026, 12, 21) else random.choice(["INR", "INR", "USD", "EUR"])
        amt = q2(Decimal(str(random.uniform(25.0, 500.0))))
        direction = random.choice(["DEBIT", "CREDIT"])
        add_adj("", "MANUAL_GL", direction, amt, cur, random_ist_dt(biz_date), False)

    # Injected DLQ rows for gl_adjustments_raw (10 rows / 250 total = 4.00%)
    adj_dlq_lines: list[str] = []
    adj_dlq_rows: list[list[str]] = []
    if is_test_day:
        base_ts = "2026-12-21T06:00:00Z"
        adj_dlq_lines.append("CORRUPT_ADJ_BAD_COLS,incomplete,broken")  # ERR_CORRUPT_RECORD
        adj_dlq_rows.extend([
            # ERR_NULL_PK
            ["", "INV-20261221-00001", "REFUND", "DEBIT", base_ts, "100.00", "INR", "DAMAGED_ITEM", "false", base_ts],
            # ERR_MISSING_ADJ_INVOICE (non-MANUAL_GL missing invoice_id)
            [f"ADJ-DLQ-NOINV-{tag}", "N/A", "REFUND", "DEBIT", base_ts, "100.00", "INR", "DAMAGED_ITEM", "false", base_ts],
            # ERR_INVALID_CURRENCY
            [f"ADJ-DLQ-CUR-{tag}", "", "MANUAL_GL", "CREDIT", base_ts, "100.00", "CAD", "MANUAL_RECLASS", "0", base_ts],
            # ERR_INVALID_ENUM (direction)
            [f"ADJ-DLQ-DIR-{tag}", "", "MANUAL_GL", "SIDEWAYS", base_ts, "100.00", "INR", "MANUAL_RECLASS", "0", base_ts],
            # ERR_BAD_TIMESTAMP
            [f"ADJ-DLQ-TS-{tag}", "", "MANUAL_GL", "DEBIT", "32/13/2026 00:00:00", "100.00", "INR", "MANUAL_RECLASS", "no", base_ts],
            # ERR_NEGATIVE_AMOUNT (adjustment_amount must be strictly > 0)
            [f"ADJ-DLQ-ZERO-{tag}", "", "MANUAL_GL", "DEBIT", base_ts, "0.00", "INR", "MANUAL_RECLASS", "false", base_ts],
            # ERR_FUTURE_DATE
            [f"ADJ-DLQ-FUT-{tag}", "", "MANUAL_GL", "DEBIT", "2026-12-25T06:00:00Z", "100.00", "INR", "MANUAL_RECLASS", "false", base_ts],
            # ERR_MISSING_FX_RATE (EUR on 2026-12-21 omitted from fx_rates.csv)
            [f"ADJ-DLQ-FX-{tag}", "", "MANUAL_GL", "CREDIT", base_ts, "50.00", "EUR", "MANUAL_RECLASS", "false", base_ts],
            # ERR_BEYOND_LOOKBACK
            [f"ADJ-DLQ-OLD-{tag}", "", "MANUAL_GL", "DEBIT", "2026-12-16T06:00:00Z", "100.00", "INR", "MANUAL_RECLASS", "false", base_ts],
        ])

    random.shuffle(adj_rows)
    adj_path = adj_dir / "gl_adjustments.csv"
    with adj_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(ADJUSTMENT_HEADERS)
        writer.writerows(adj_rows)
        writer.writerows(adj_dlq_rows)
        for line in adj_dlq_lines:
            f.write(line + "\n")

    inv_dlq_total = len(inv_dlq_rows) + len(inv_dlq_lines)
    adj_dlq_total = len(adj_dlq_rows) + len(adj_dlq_lines)
    return {
        "inv_total": len(inv_rows) + inv_dlq_total,
        "inv_dlq": inv_dlq_total,
        "pay_total": len(pay_lines),
        "pay_dlq": pay_dlq_count,
        "adj_total": len(adj_rows) + adj_dlq_total,
        "adj_dlq": adj_dlq_total,
    }


def main() -> None:
    fx_count = write_fx_rates()
    print(f"Generated fx_rates.csv: {fx_count} rows (EUR intentionally omitted for 2026-12-21)\n")
    print(f"{'ingest_date':<12} | {'invoices (DLQ%)':<19} | {'payments (DLQ%)':<19} | {'gl_adj (DLQ%)':<19}")
    print("-" * 78)
    for d in INGEST_DATES:
        s = generate_batch(d)
        ip = 100 * s["inv_dlq"] / s["inv_total"]
        pp = 100 * s["pay_dlq"] / s["pay_total"]
        ap = 100 * s["adj_dlq"] / s["adj_total"]
        print(
            f"{d.isoformat():<12} | "
            f"{s['inv_total']:>3} ({s['inv_dlq']:>2}, {ip:4.1f}%)     | "
            f"{s['pay_total']:>3} ({s['pay_dlq']:>2}, {pp:4.1f}%)     | "
            f"{s['adj_total']:>3} ({s['adj_dlq']:>2}, {ap:4.1f}%)"
        )
    print(f"\nDone! Bronze files written to: {OUT_ROOT.resolve()}")


if __name__ == "__main__":
    main()
