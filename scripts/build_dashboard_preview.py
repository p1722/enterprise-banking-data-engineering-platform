"""Build a self-contained HTML banking dashboard from local Gold/Silver CSVs."""

from __future__ import annotations

import argparse
import csv
import html
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path


def rows(path: Path):
    if not path.exists():
        return
    with path.open("r", encoding="utf-8", newline="") as handle:
        yield from csv.DictReader(handle)


def amount(value: str | None) -> Decimal:
    try:
        return Decimal(value or "0")
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def money(value: Decimal) -> str:
    return f"₹{value:,.2f}"


def bar_chart(title: str, data: list[tuple[str, Decimal]], color: str = "#08a6a6") -> str:
    data = data[:12]
    max_value = max((value for _, value in data), default=Decimal(1)) or Decimal(1)
    body = []
    for index, (label, value) in enumerate(data):
        y = 24 + index * 28
        width = max(2, float(value / max_value) * 400)
        body.append(
            f'<text x="0" y="{y + 13}" class="chart-label">{html.escape(label[:18])}</text>'
            f'<rect x="150" y="{y}" width="{width:.1f}" height="17" rx="6" fill="{color}" />'
            f'<text x="{160 + width:.1f}" y="{y + 13}" class="chart-value">{html.escape(f"{value:,.0f}")}</text>'
        )
    height = max(80, 40 + len(data) * 28)
    return f'<article class="panel"><h3>{html.escape(title)}</h3><svg viewBox="0 0 650 {height}" role="img" aria-label="{html.escape(title)}">{"".join(body)}</svg></article>'


def table(headers: list[str], data: list[list[str]]) -> str:
    head = "".join(f"<th>{html.escape(value)}</th>" for value in headers)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(value)}</td>" for value in row) + "</tr>" for row in data)
    return f"<div class='table-wrap'><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>"


def build_dashboard(data_root: Path, output: Path) -> dict:
    gold = data_root / "gold"
    silver = data_root / "silver"
    count = 0
    successful = failed = 0
    total_value = Decimal(0)
    customer_stats: dict[str, dict] = defaultdict(lambda: {"count": 0, "value": Decimal(0)})
    for row in rows(gold / "fact_transactions.csv"):
        count += 1
        value = amount(row.get("transaction_amount"))
        total_value += value
        successful += row.get("transaction_status") == "SUCCESS"
        failed += row.get("transaction_status") == "FAILED"
        customer = customer_stats[row.get("customer_id", "")]
        customer["count"] += 1
        customer["value"] += value

    anomalies = list(rows(gold / "anomaly_flags.csv"))
    methods: Counter = Counter()
    for row in rows(silver / "payments.csv"):
        key = (row.get("payment_method", "UNKNOWN"), row.get("payment_status", "UNKNOWN"))
        methods[key] += 1
    loans = list(rows(gold / "loan_metrics.csv"))
    loan_total = sum((amount(row.get("total_loan_amount")) for row in loans), Decimal(0))
    success_pct = 100 * successful / count if count else 0
    failed_pct = 100 * failed / count if count else 0
    cards = [
        ("Transaction volume", f"{count:,}", "all validated Gold facts"),
        ("Transaction value", money(total_value), "synthetic INR amounts"),
        ("Successful", f"{success_pct:.1f}%", f"{successful:,} transactions"),
        ("Failed", f"{failed_pct:.1f}%", f"{failed:,} transactions"),
        ("Average amount", money(total_value / count if count else Decimal(0)), "per validated transaction"),
        ("Anomaly signals", f"{len(anomalies):,}", "requires analyst review"),
        ("Loan portfolio", money(loan_total), f"{sum(int(row['loan_count']) for row in loans):,} synthetic loans"),
    ]
    card_html = "".join(f"<article class='metric'><span>{html.escape(label)}</span><strong>{html.escape(value)}</strong><small>{html.escape(note)}</small></article>" for label, value, note in cards)
    daily_rows = list(rows(gold / "daily_metrics.csv"))
    daily_data = [(row["transaction_date"], Decimal(row["transaction_count"])) for row in daily_rows[-12:]]
    monthly_rows = list(rows(gold / "monthly_metrics.csv"))
    monthly_data = [(row["transaction_month"], Decimal(row["transaction_count"])) for row in monthly_rows[-12:]]
    channel_rows = list(rows(gold / "channel_metrics.csv"))
    channel_data = [(row["source_channel"], Decimal(row["transaction_count"])) for row in sorted(channel_rows, key=lambda row: int(row["transaction_count"]), reverse=True)]
    branch_rows = sorted(rows(gold / "branch_metrics.csv") or [], key=lambda row: Decimal(row["total_amount"]), reverse=True)
    branch_data = [(row["branch_id"], amount(row["total_amount"])) for row in branch_rows]
    customer_rows = sorted(customer_stats.items(), key=lambda item: item[1]["value"], reverse=True)[:10]
    customer_table = table(["Synthetic customer ID", "Transactions", "Transaction value"], [[key, f"{value['count']:,}", money(value["value"])] for key, value in customer_rows])
    branch_table = table(["Branch ID", "Transactions", "Successful", "Transaction value", "Success rate"], [[row["branch_id"], f"{int(row['transaction_count']):,}", f"{int(row['successful_count']):,}", money(amount(row["total_amount"])), f"{row['success_rate_pct']}%"] for row in branch_rows[:10]])
    anomaly_table = table(["Transaction ID", "Rule", "Reason", "Review"], [[row["transaction_id"], row["rule_id"], row["reason"], row["review_status"]] for row in anomalies[:20]])
    payment_table = table(["Payment method", "Status", "Payment count"], [[method, status, f"{value:,}"] for (method, status), value in methods.most_common()])
    loan_table = table(["Loan status", "Loan count", "Amount"], [[row["loan_status"], f"{int(row['loan_count']):,}", money(amount(row["total_loan_amount"]))] for row in loans])
    source_tag = f"Built from {gold / 'fact_transactions.csv'}"
    document = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Banking Analytics | Synthetic Data</title>
<style>
:root{{--ink:#142b3b;--muted:#607685;--paper:#f5f7f7;--panel:#fff;--teal:#08a6a6;--navy:#102e43;--orange:#e38f45;--line:#e5ecef}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--paper);color:var(--ink);font:15px/1.45 Segoe UI,Arial,sans-serif}}
header{{background:linear-gradient(120deg,#102e43,#1d5668);color:#fff;padding:28px max(22px,calc((100vw - 1240px)/2)) 25px}}
header h1{{margin:0;font-size:26px}}header p{{color:#c9dce1;margin:5px 0 0}}nav{{display:flex;gap:18px;flex-wrap:wrap;margin-top:20px}}nav a{{color:#d7eff0;text-decoration:none;font-weight:600;font-size:13px}}
main{{max-width:1240px;margin:24px auto;padding:0 20px}}.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px}}
.metric,.panel{{background:var(--panel);border:1px solid var(--line);border-radius:14px;box-shadow:0 4px 14px #17364b0a}}
.metric{{padding:16px;min-height:118px}}.metric span,.metric small{{display:block;color:var(--muted)}}.metric strong{{display:block;font-size:23px;margin:8px 0;color:var(--navy)}}.metric small{{font-size:12px}}
section{{margin:28px 0;scroll-margin-top:18px}}h2{{font-size:20px;margin:0 0 12px}}.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(330px,1fr));gap:14px}}.panel{{padding:18px;overflow:hidden}}.panel h3{{margin:0 0 14px;font-size:15px}}svg{{width:100%;height:auto;max-height:360px}}.chart-label{{font-size:12px;fill:var(--muted)}}.chart-value{{font-size:11px;fill:var(--ink)}}
.table-wrap{{overflow:auto;background:#fff;border:1px solid var(--line);border-radius:12px}}table{{width:100%;border-collapse:collapse;font-size:13px}}th,td{{padding:11px 13px;text-align:left;border-bottom:1px solid var(--line)}}th{{color:var(--muted);background:#f8fbfb;font-weight:650}}tr:last-child td{{border:0}}.badge{{color:#79541e;background:#fff1d8;padding:4px 8px;border-radius:20px;font-size:11px;font-weight:700}}
footer{{color:var(--muted);padding:20px 0 42px;font-size:12px}}.notice{{border-left:4px solid var(--orange);padding:10px 14px;background:#fff9ef;border-radius:7px;margin:16px 0;color:#654a27}}
@media(max-width:600px){{header{{padding:22px}}main{{padding:0 12px}}nav{{gap:11px}}}}
</style></head><body>
<header><h1>Banking Analytics</h1><p>Synthetic portfolio dashboard · Local Gold layer · All anomaly signals require review</p>
<nav><a href="#overview">Overview</a><a href="#customers">Customers</a><a href="#payments">Payments</a><a href="#branches">Branches</a><a href="#loans">Loans</a><a href="#anomalies">Anomalies</a></nav></header>
<main><div class="notice">All records shown are synthetic. A rule flag is an investigation signal, not a confirmed fraud finding.</div>
<div class="kpis">{card_html}</div>
<section id="overview"><h2>Transaction Overview</h2><div class="grid">{bar_chart('Daily volume · most recent active dates', daily_data)}{bar_chart('Monthly volume', monthly_data, '#df9154')}{bar_chart('Transaction volume by channel', channel_data, '#3479a1')}</div></section>
<section id="customers"><h2>Customer Analytics</h2><article class="panel"><h3>Top synthetic customers by transaction value</h3>{customer_table}</article></section>
<section id="payments"><h2>Payment Analytics</h2><article class="panel"><h3>Payment method distribution</h3>{payment_table}</article></section>
<section id="branches"><h2>Branch Performance</h2><div class="grid">{bar_chart('Transaction value by branch', branch_data, '#df9154')}<article class="panel"><h3>Top branch metrics</h3>{branch_table}</article></div></section>
<section id="loans"><h2>Loan Analytics</h2><article class="panel"><h3>Portfolio by loan status</h3>{loan_table}</article></section>
<section id="anomalies"><h2>Anomaly Monitoring</h2><article class="panel"><h3>{len(anomalies):,} flagged record(s) · review queue</h3>{anomaly_table}</article></section>
<footer>{html.escape(source_tag)}. Regenerate with scripts/build_dashboard_preview.py. Amounts are synthetic INR examples.</footer></main></body></html>"""
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(document, encoding="utf-8")
    return {"transactions": count, "anomaly_flags": len(anomalies), "html_bytes": len(document.encode("utf-8"))}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--output", type=Path, default=Path("dashboards/preview.html"))
    args = parser.parse_args()
    summary = build_dashboard(args.data_root, args.output)
    print(f"Dashboard written to {args.output.resolve()}: {summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
