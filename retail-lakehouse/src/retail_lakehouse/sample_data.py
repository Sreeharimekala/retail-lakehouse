"""Deterministic source-system simulator.

Generates three batches of retail data that deliberately contain the problems
a real pipeline must survive:

    B001  initial full load                 duplicates, bad dates, orphan FKs,
                                            invalid status codes, negative qty
    B002  incremental: new + CHANGED rows   customer attribute changes (SCD2),
                                            product price changes (Type 1)
    B003  late-arriving updates + replay    order status updates with later
                                            updated_at, and a *replayed* file
                                            (same rows again) to prove MERGE
                                            is idempotent

Everything is seeded, so every learner gets identical data and identical
expected results (see docs/data_dictionary.md for the expected counts).

Files are written with plain Python I/O so the same code works against a
Unity Catalog volume (/Volumes/...) on Databricks and a local folder.
"""
from __future__ import annotations

import csv
import json
import os
import random
from datetime import date, datetime, timedelta
from typing import Dict, List

Row = Dict[str, object]

FIRST = ["Aarav", "Diya", "Rahul", "Priya", "Vikram", "Ananya", "Kiran", "Meera",
         "Arjun", "Sneha", "Rohan", "Isha", "Nikhil", "Pooja", "Siddharth", "Neha",
         "Karan", "Riya", "Aditya", "Tanvi"]
LAST = ["Sharma", "Patel", "Reddy", "Iyer", "Nair", "Gupta", "Singh", "Das",
        "Mehta", "Joshi", "Kulkarni", "Rao", "Bose", "Chopra", "Menon"]
CITIES = [("Bengaluru", "KA"), ("Mumbai", "MH"), ("Chennai", "TN"), ("Hyderabad", "TS"),
          ("Pune", "MH"), ("Delhi", "DL"), ("Kolkata", "WB"), ("Kochi", "KL")]
SEGMENTS = ["Consumer", "Corporate", "Home Office"]
CATEGORIES = {
    "Electronics": ["Phones", "Laptops", "Audio", "Accessories"],
    "Home": ["Kitchen", "Furniture", "Decor"],
    "Fashion": ["Men", "Women", "Footwear"],
    "Grocery": ["Snacks", "Beverages", "Staples"],
}
STATUSES = ["PLACED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
CHANNELS = ["WEB", "APP", "STORE"]
PAY_METHODS = ["UPI", "CARD", "COD", "NETBANKING", "WALLET"]
WAREHOUSES = ["WH-BLR", "WH-MUM", "WH-DEL"]

BATCH_DATES = {"B001": date(2025, 11, 1), "B002": date(2025, 11, 2), "B003": date(2025, 11, 3)}


def _ts(d: date, rng: random.Random) -> str:
    t = datetime(d.year, d.month, d.day, rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59))
    return t.strftime("%Y-%m-%d %H:%M:%S")


def _money(x: float) -> str:
    return f"{x:.2f}"


# --------------------------------------------------------------------------------------
# Entity generators
# --------------------------------------------------------------------------------------
def _customers(rng: random.Random, ids: range, as_of: date, dirty: bool) -> List[Row]:
    rows: List[Row] = []
    for cid in ids:
        city, state = rng.choice(CITIES)
        fn, ln = rng.choice(FIRST), rng.choice(LAST)
        email = f"{fn}.{ln}{cid}@example.com".lower()
        if dirty and rng.random() < 0.08:
            email = "  " + email.upper() + " "          # whitespace / case -> Silver normalises
        if dirty and rng.random() < 0.02:
            email = ""                                   # empty string -> NULL -> rejected
        rows.append({
            "customer_id": f"C{cid:05d}",
            "first_name": fn, "last_name": ln, "email": email,
            "phone": f"+91-9{rng.randint(100000000, 999999999)}",
            "city": city, "state": state, "country": "IN",
            "segment": rng.choice(SEGMENTS),
            "updated_at": _ts(as_of, rng),
        })
    return rows


def _products(rng: random.Random, ids: range, as_of: date, dirty: bool) -> List[Row]:
    rows: List[Row] = []
    for pid in ids:
        cat = rng.choice(list(CATEGORIES))
        sub = rng.choice(CATEGORIES[cat])
        price = round(rng.uniform(99, 59999), 2)
        rows.append({
            "product_id": f"P{pid:04d}",
            "product_name": f"{sub} Item {pid}",
            "category": cat, "sub_category": sub,
            "unit_price": _money(price), "cost": _money(price * rng.uniform(0.5, 0.8)),
            "updated_at": _ts(as_of, rng),
        })
    if dirty:
        rows[3]["unit_price"] = "-10.00"                 # negative price -> rejected
        rows[5]["unit_price"] = "abc"                    # non-numeric -> try_cast NULL -> rejected
    return rows


def _orders(rng, order_ids: range, customer_ids: List[str], product_ids: List[str],
            as_of: date, dirty: bool):
    orders, items, payments = [], [], []
    item_seq = order_ids.start * 10
    for oid in order_ids:
        cid = rng.choice(customer_ids)
        d = as_of - timedelta(days=rng.randint(0, 6))
        status = rng.choices(STATUSES, weights=[10, 20, 25, 35, 6, 4])[0]
        order_ts = _ts(d, rng)
        orders.append({
            "order_id": f"O{oid:06d}", "customer_id": cid,
            "order_date": d.isoformat(), "order_ts": order_ts,
            "status": status, "channel": rng.choice(CHANNELS),
            "updated_at": order_ts,
        })
        total = 0.0
        for _ in range(rng.randint(1, 4)):
            item_seq += 1
            pid = rng.choice(product_ids)
            qty = rng.randint(1, 5)
            price = round(rng.uniform(99, 59999), 2)
            disc = round(price * qty * rng.choice([0, 0, 0, 0.05, 0.1]), 2)
            total += price * qty - disc
            items.append({
                "order_item_id": f"OI{item_seq:08d}", "order_id": f"O{oid:06d}",
                "product_id": pid, "quantity": qty,
                "unit_price": round(price, 2), "discount": disc,
            })
        if status != "PLACED":
            payments.append({
                "payment_id": f"PAY{oid:06d}", "order_id": f"O{oid:06d}",
                "payment_method": rng.choice(PAY_METHODS),
                "amount": round(total, 2), "payment_ts": order_ts,
                "status": "FAILED" if status == "CANCELLED" else "SUCCESS",
            })
    if dirty:
        orders[0]["customer_id"] = "C99999"              # orphan FK -> rejected
        orders[1]["customer_id"] = "C99998"
        orders[2]["status"] = "SHIPED"                   # typo status -> rejected
        orders[3]["status"] = "delivered"                # lower case -> normalised, kept
        orders[4]["order_date"] = "2025/13/45"           # bad date -> try_to_date NULL -> rejected
        items[0]["quantity"] = 0                         # non-positive qty -> rejected
        items[1]["quantity"] = -2
        items[2]["product_id"] = "P9999"                 # orphan product -> rejected
    return orders, items, payments


def _inventory(rng, product_ids: List[str], snapshot: date) -> List[Row]:
    rows = []
    for pid in product_ids:
        for wh in WAREHOUSES:
            on_hand = rng.randint(0, 500)
            rows.append({
                "snapshot_date": snapshot.isoformat(), "product_id": pid, "warehouse_id": wh,
                "on_hand_qty": on_hand, "reserved_qty": rng.randint(0, min(on_hand, 50)),
            })
    return rows


def _duplicate_some(rng: random.Random, rows: List[Row], frac: float = 0.02) -> List[Row]:
    """Append exact duplicates of a few rows (source systems do this)."""
    dups = [dict(r) for r in rows if rng.random() < frac]
    return rows + dups


# --------------------------------------------------------------------------------------
# Batch assembly
# --------------------------------------------------------------------------------------
def generate_batch(batch_id: str) -> Dict[str, List[Row]]:
    """Return {entity: rows} for the given batch. Deterministic per batch."""
    if batch_id not in BATCH_DATES:
        raise ValueError(f"Unknown batch_id {batch_id!r}; expected one of {list(BATCH_DATES)}")
    as_of = BATCH_DATES[batch_id]
    rng = random.Random(f"retail-{batch_id}")

    all_customer_ids = [f"C{i:05d}" for i in range(1, 201)]
    all_product_ids = [f"P{i:04d}" for i in range(1, 41)]

    if batch_id == "B001":
        customers = _customers(rng, range(1, 201), as_of, dirty=True)
        products = _products(rng, range(1, 41), as_of, dirty=True)
        orders, items, payments = _orders(rng, range(1, 601), all_customer_ids, all_product_ids, as_of, dirty=True)

    elif batch_id == "B002":
        # 30 new customers + 25 changed existing ones (city / segment -> SCD2 new version)
        customers = _customers(rng, range(201, 231), as_of, dirty=False)
        changed = _customers(rng, range(1, 26), as_of, dirty=False)
        for c in changed:
            c["segment"] = "Corporate"
        customers += changed
        # 5 new products + 10 price changes (Type 1 overwrite)
        products = _products(rng, range(41, 46), as_of, dirty=False)
        repriced = _products(rng, range(1, 11), as_of, dirty=False)
        products += repriced
        cust_ids = all_customer_ids + [f"C{i:05d}" for i in range(201, 231)]
        prod_ids = all_product_ids + [f"P{i:04d}" for i in range(41, 46)]
        orders, items, payments = _orders(rng, range(601, 1001), cust_ids, prod_ids, as_of, dirty=False)

    else:  # B003: late-arriving updates + replay
        customers, products = [], []
        cust_ids = all_customer_ids + [f"C{i:05d}" for i in range(201, 231)]
        prod_ids = all_product_ids + [f"P{i:04d}" for i in range(41, 46)]
        orders, items, payments = _orders(rng, range(1001, 1301), cust_ids, prod_ids, as_of, dirty=False)
        # 60 status updates for earlier orders, with a LATER updated_at
        prev = generate_batch("B002")["orders"] + generate_batch("B001")["orders"]
        prev_clean = [o for o in prev if o["status"] in ("PLACED", "PAID", "SHIPPED")]
        for o in rng.sample(prev_clean, 60):
            upd = dict(o)
            upd["status"] = "DELIVERED"
            upd["updated_at"] = _ts(as_of, rng)
            orders.append(upd)
        # Replay: 50 B002 orders arrive AGAIN unchanged (must not duplicate in Silver)
        orders += rng.sample(generate_batch("B002")["orders"], 50)

    inventory = _inventory(rng, all_product_ids, as_of)

    return {
        "customers": _duplicate_some(rng, customers),
        "products": products,
        "orders": _duplicate_some(rng, orders),
        "order_items": _duplicate_some(rng, items),
        "payments": payments,
        "inventory": inventory,
    }


# --------------------------------------------------------------------------------------
# File writer
# --------------------------------------------------------------------------------------
def write_batch(root: str, batch_id: str, formats: Dict[str, str]) -> Dict[str, str]:
    """Write every entity of a batch under root/<entity>/batch_id=<B>/.

    Returns {entity: file_path}. Overwrites if re-run (generation is deterministic).
    """
    data = generate_batch(batch_id)
    written = {}
    for entity, rows in data.items():
        if not rows:
            continue
        folder = os.path.join(root, entity, f"batch_id={batch_id}")
        os.makedirs(folder, exist_ok=True)
        fmt = formats[entity]
        path = os.path.join(folder, f"{entity}_{batch_id}.{fmt}")
        if fmt == "csv":
            with open(path, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                w.writeheader()
                w.writerows(rows)
        else:  # json lines
            with open(path, "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r) + "\n")
        written[entity] = path
    return written
