"""Order quality rules. A row either passes every rule or is set aside with a reason."""
from datetime import datetime


def _valid_timestamp(value):
    try:
        datetime.strptime(value or "", "%Y-%m-%dT%H:%M:%SZ")
        return True
    except ValueError:
        return False


def reason_to_reject(row, seen_ids, product_ids):
    if not row.get("order_id"):
        return "missing order id"
    if not isinstance(row.get("quantity"), int) or row["quantity"] <= 0:
        return "quantity not positive"
    if not isinstance(row.get("unit_price"), (int, float)) or row["unit_price"] <= 0:
        return "price not positive"
    if not _valid_timestamp(row.get("ordered_at")):
        return "unreadable timestamp"
    if row.get("product_id") not in product_ids:
        return "unknown product"
    # Checked last: only a second good copy is a duplicate. A good copy after a bad one is kept.
    if row["order_id"] in seen_ids:
        return "duplicate order id"
    return None


def split(rows, product_ids):
    """Return (clean, rejected). Rejected rows keep their original values plus a reason."""
    clean, rejected, seen = [], [], set()
    for row in rows:
        reason = reason_to_reject(row, seen, product_ids)
        if reason:
            rejected.append({**row, "reject_reason": reason})
        else:
            seen.add(row["order_id"])
            clean.append({**row, "amount": round(row["quantity"] * row["unit_price"], 2)})
    return clean, rejected
