"""Local, runnable version of the AWS pipeline (bronze -> silver -> gold).

On AWS the same stages run as: S3 (bronze) -> Glue ETL (silver) ->
S3/Athena or Redshift (gold), orchestrated by Step Functions.
Standard library only, so anyone can run the demo without an AWS account.
"""
import csv, json, os
from collections import defaultdict
from datetime import datetime

BASE = os.path.join(os.path.dirname(__file__), "..")
RAW = os.path.join(BASE, "data", "sample_orders.csv")
OUT = os.path.join(BASE, "output")

def bronze():
    with open(RAW, newline="") as f:
        return list(csv.DictReader(f))

def silver(rows):
    """Clean, de-duplicate and validate. Bad rows go to quarantine, not gold."""
    clean, quarantine, seen = [], [], set()
    for r in rows:
        reasons = []
        if not r["customer_id"]:
            reasons.append("missing customer_id")
        try:
            datetime.strptime(r["order_date"], "%Y-%m-%d")
        except ValueError:
            reasons.append("invalid order_date")
        try:
            qty, price = int(r["quantity"]), float(r["unit_price"])
            if qty <= 0:
                reasons.append("quantity must be positive")
        except ValueError:
            reasons.append("invalid quantity/price"); qty = price = 0
        if r["order_id"] in seen:
            reasons.append("duplicate order_id")
        seen.add(r["order_id"])
        if reasons:
            quarantine.append({**r, "quarantine_reason": "; ".join(reasons)})
        else:
            clean.append({**r, "quantity": qty, "unit_price": price,
                          "revenue": round(qty * price, 2),
                          "partition_date": r["order_date"]})
    return clean, quarantine

def gold(clean):
    """Daily revenue by product (completed orders only) - the Athena/Redshift layer."""
    agg = defaultdict(lambda: {"orders": 0, "units": 0, "revenue": 0.0})
    for r in clean:
        if r["status"] != "completed":
            continue
        k = (r["order_date"], r["product"])
        agg[k]["orders"] += 1; agg[k]["units"] += r["quantity"]
        agg[k]["revenue"] = round(agg[k]["revenue"] + r["revenue"], 2)
    return [{"order_date": d, "product": p, **v} for (d, p), v in sorted(agg.items())]

def main():
    os.makedirs(OUT, exist_ok=True)
    raw = bronze(); clean, quarantine = silver(raw); summary = gold(clean)
    for name, data in [("silver_orders", clean), ("quarantine", quarantine), ("gold_daily_revenue", summary)]:
        with open(os.path.join(OUT, f"{name}.json"), "w") as f:
            json.dump(data, f, indent=2)
    print(f"bronze={len(raw)} silver={len(clean)} quarantined={len(quarantine)} gold_rows={len(summary)}")
    for row in summary:
        print(row)
    return raw, clean, quarantine, summary

if __name__ == "__main__":
    main()
