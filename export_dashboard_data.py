#!/usr/bin/env python3
"""Export transaction data from Google Sheets to JSON for the dashboard."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, List

# Reuse categorization logic from the sync script
from sync_hdfc_expenses import (
    MONTHLY_BUDGET,
    categorize_merchant,
    load_dotenv,
    run_google_cli,
)

OUTPUT_FILE = Path(__file__).parent / "dashboard_data.json"


def main() -> int:
    parser = argparse.ArgumentParser(description="Export Google Sheets dashboard data")
    parser.add_argument("--cli", choices=["gog", "gws"])
    args = parser.parse_args()
    load_dotenv(Path(".env").resolve())
    cli = args.cli or os.getenv("GOOGLE_CLI", "gog")
    account = os.getenv("GOG_ACCOUNT") or None
    spreadsheet_id = os.getenv("SPREADSHEET_ID")
    if not spreadsheet_id:
        print("SPREADSHEET_ID not set", file=sys.stderr)
        return 1

    # Resolve tab name
    metadata = run_google_cli(["sheets", "metadata", spreadsheet_id], account, cli)
    tabs = [
        s["properties"]["title"]
        for s in metadata.get("sheets", [])
        if "properties" in s
    ]
    tab = "Transactions" if "Transactions" in tabs else (tabs[0] if tabs else "Sheet1")

    payload = run_google_cli(["sheets", "get", spreadsheet_id, f"{tab}!A:M"], account, cli)
    return export_rows(payload.get("values", []))


def export_rows(rows: List[List[Any]], output_file: Path = OUTPUT_FILE) -> int:
    """Write dashboard JSON for sheet *rows* (header row first)."""
    if len(rows) < 2:
        print("No data rows found", file=sys.stderr)
        return 1

    transactions = []
    foreign_currency_transactions = []
    category_totals: dict[str, float] = defaultdict(float)
    monthly: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    monthly_totals: dict[str, float] = defaultdict(float)
    merchant_totals: dict[str, float] = defaultdict(float)

    for row in rows[1:]:
        raw_date = str(row[0]).lstrip("'").strip() if row else ""
        currency = row[12].strip() if len(row) > 12 and row[12] else "INR"
        original_amount = row[11] if len(row) > 11 else (row[1] if len(row) > 1 else "")
        if currency != "INR":
            foreign_currency_transactions.append({
                "date": raw_date,
                "merchant": row[3] if len(row) > 3 else "",
                "original_amount": original_amount,
                "currency": currency,
                "message_id": row[7] if len(row) > 7 else "",
            })
            continue
        try:
            amount = float(str(row[1]).replace(",", "")) if len(row) > 1 else 0.0
        except ValueError:
            continue

        mode = row[2].strip() if len(row) > 2 else ""
        merchant = row[3].strip() if len(row) > 3 else ""
        tag = row[10].strip() if len(row) > 10 else ""
        snippet = row[8].strip() if len(row) > 8 else ""

        if not tag:
            tag = categorize_merchant(merchant, snippet)
        if not tag:
            tag = "Uncategorized"

        month_key = raw_date[:7] if len(raw_date) >= 7 else "unknown"

        transactions.append({
            "date": raw_date,
            "amount": amount,
            "mode": mode,
            "merchant": merchant,
            "category": tag,
            "currency": currency,
            "original_amount": original_amount,
        })

        category_totals[tag] += amount
        monthly[month_key][tag] += amount
        monthly_totals[month_key] += amount
        if merchant:
            merchant_totals[merchant] += amount

    # Sort merchants by total spend
    top_merchants = sorted(merchant_totals.items(), key=lambda x: -x[1])[:20]

    # Build monthly breakdown sorted by month
    months_sorted = sorted(monthly.keys())
    all_categories = sorted(category_totals.keys(), key=lambda c: -category_totals[c])

    monthly_breakdown = []
    for m in months_sorted:
        entry = {"month": m, "total": monthly_totals[m]}
        for cat in all_categories:
            entry[cat] = monthly[m].get(cat, 0)
        monthly_breakdown.append(entry)

    output = {
        "generated_at": __import__("datetime").datetime.now().isoformat(),
        "transaction_count": len(transactions),
        "transactions": transactions,
        "foreign_currency_transactions": foreign_currency_transactions,
        "categories": all_categories,
        "category_totals": dict(category_totals),
        "monthly_breakdown": monthly_breakdown,
        "months": months_sorted,
        "budget": MONTHLY_BUDGET,
        "top_merchants": [{"name": n, "total": t} for n, t in top_merchants],
    }

    output_file.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(f"Exported {len(transactions)} transactions to {output_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
