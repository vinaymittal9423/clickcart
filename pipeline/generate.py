"""Synthetic e-commerce data: customers, products, orders and click events.

Everything is derived from a seed, so the same day always produces the same data.
That is what makes re-running a past day testable.
"""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad", "Pune", "Kolkata", "Jaipur"]
SEGMENTS = ["new", "regular", "loyal"]
CATALOG = {
    "Electronics": [("Wireless earbuds", 2499), ("Phone stand", 399), ("Power bank", 1599), ("Smart watch", 4999)],
    "Home": [("Steel bottle", 649), ("Table lamp", 1199), ("Cotton bedsheet", 1399), ("Storage box", 499)],
    "Fashion": [("Running shoes", 3299), ("Denim jacket", 2199), ("Cotton kurta", 899), ("Canvas belt", 449)],
    "Books": [("SQL workbook", 549), ("Mystery novel", 350), ("Travel diary", 299), ("Puzzle book", 199)],
}
STATUSES = ["placed", "paid", "shipped", "delivered"]


def products():
    rows, n = [], 1
    for category, items in CATALOG.items():
        for name, price in items:
            rows.append({"product_id": f"P{n:03d}", "product_name": name, "category": category, "list_price": price})
            n += 1
    return rows


def customers(count, seed=7, day=None):
    """A daily snapshot. A few customers move city each day, which feeds the type 2 dimension."""
    rng = random.Random(seed)
    rows = [
        {"customer_id": f"C{i:05d}", "city": rng.choice(CITIES), "segment": rng.choice(SEGMENTS)}
        for i in range(1, count + 1)
    ]
    if day:
        moves = random.Random(f"moves-{day}")
        for row in moves.sample(rows, max(1, count // 100)):
            row["city"] = moves.choice([c for c in CITIES if c != row["city"]])
    for row in rows:
        row["snapshot_date"] = day
    return rows


def _corrupt(row, rng):
    """Break a row the way real sources break rows."""
    kind = rng.choice(["missing_id", "bad_quantity", "bad_price", "bad_timestamp", "unknown_product"])
    if kind == "missing_id":
        row["order_id"] = None
    elif kind == "bad_quantity":
        row["quantity"] = rng.choice([0, -2])
    elif kind == "bad_price":
        row["unit_price"] = -abs(row["unit_price"])
    elif kind == "bad_timestamp":
        row["ordered_at"] = "31/02/2026 25:61"
    else:
        row["product_id"] = "P999"


def orders(count, day, seed="orders", bad_rate=0.0, customer_count=500):
    rng = random.Random(f"{seed}-{day}")
    catalog = products()
    start = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    rows = []
    for i in range(1, count + 1):
        product = rng.choice(catalog)
        # Evening-heavy traffic, like a real shop.
        second = int(min(86399, max(0, rng.gauss(18.5, 4) * 3600)))
        row = {
            "order_id": f"{day.replace('-', '')}-{i:06d}",
            "customer_id": f"C{rng.randint(1, customer_count):05d}",
            "product_id": product["product_id"],
            "quantity": rng.choices([1, 2, 3, 4], [70, 18, 8, 4])[0],
            "unit_price": round(product["list_price"] * rng.choice([1, 1, 1, 0.9, 0.8]), 2),
            "city": rng.choice(CITIES),
            "status": rng.choice(STATUSES),
            "ordered_at": (start + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        if rng.random() < bad_rate:
            # One bad row in five is a duplicate delivery of the previous order.
            if rows and rng.random() < 0.2:
                row = dict(rows[-1])
            else:
                _corrupt(row, rng)
        rows.append(row)
    return rows


def clicks(sessions, day, seed="clicks", customer_count=500):
    """Each session views products, and some sessions go on to add to cart and buy."""
    rng = random.Random(f"{seed}-{day}")
    catalog = products()
    start = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    rows = []
    for s in range(1, sessions + 1):
        session = f"S{day.replace('-', '')}{s:06d}"
        customer = f"C{rng.randint(1, customer_count):05d}"
        at = start + timedelta(seconds=rng.randint(0, 86000))
        for _ in range(rng.randint(1, 5)):
            product = rng.choice(catalog)
            path = ["view"]
            if rng.random() < 0.28:
                path.append("cart")
                if rng.random() < 0.45:
                    path.append("purchase")
            for event in path:
                at += timedelta(seconds=rng.randint(3, 60))
                rows.append({
                    "event_id": f"{session}-{len(rows)}",
                    "session_id": session,
                    "customer_id": customer,
                    "product_id": product["product_id"],
                    "event_type": event,
                    "event_at": at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                })
    return rows


def write_jsonl(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    return len(rows)


def main():
    from pipeline import markers

    p = argparse.ArgumentParser()
    p.add_argument("--day", required=True, help="YYYY-MM-DD")
    p.add_argument("--orders", type=int, default=50_000)
    p.add_argument("--sessions", type=int, default=60_000)
    p.add_argument("--customers", type=int, default=5_000)
    p.add_argument("--bad-rate", type=float, default=0.02)
    p.add_argument("--lake", default="lake")
    a = p.parse_args()

    raw = Path(a.lake) / "raw"
    order_rows = orders(a.orders, a.day, bad_rate=a.bad_rate, customer_count=a.customers)
    counts = {
        "orders": write_jsonl(raw / f"orders/day={a.day}/orders.jsonl", order_rows),
        "clicks": write_jsonl(raw / f"clicks/day={a.day}/clicks.jsonl",
                              clicks(a.sessions, a.day, customer_count=a.customers)),
        "customers": write_jsonl(raw / f"customers/day={a.day}/customers.jsonl", customers(a.customers, day=a.day)),
        "products": write_jsonl(raw / "products/products.jsonl", products()),
    }
    for name, n in counts.items():
        print(f"wrote {n} {name}")
        markers.metric(f"{name} written", n)
    cols = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "ordered_at"]
    markers.table("Raw orders, exactly as received", cols, [[r[c] for c in cols] for r in order_rows[:5]])


if __name__ == "__main__":
    main()
