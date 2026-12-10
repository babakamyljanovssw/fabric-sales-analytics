"""Generate synthetic raw (Bronze) exports for a fictional outdoor-gear retailer.

The files are deliberately messy, the way real exports are: mixed date formats,
inconsistent channel labels, duplicate rows, cancelled orders, bad quantities.
The Silver notebook cleans all of this.

Usage: python src/generate_raw_data.py  (writes to data/bronze/)
"""
import bisect
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

import numpy as np

SEED = 42
START, END = date(2024, 1, 1), date(2025, 12, 31)
OUT = Path(__file__).resolve().parents[1] / "data" / "bronze"

rng = np.random.default_rng(SEED)
random.seed(SEED)

# --- products -------------------------------------------------------------
CATALOG = {
    ("Camping", "Tents"): [("Ridge 2P Tent", 289), ("Ridge 4P Tent", 429), ("Summit Ultralight Tent", 549), ("Basecamp 6P Tent", 649)],
    ("Camping", "Sleeping"): [("Alpine Down Bag -5C", 329), ("Trail Synthetic Bag", 149), ("Air Pad Insulated", 119), ("Camp Pillow", 29)],
    ("Camping", "Cooking"): [("Titan Stove", 89), ("Nest Cook Set", 69), ("Fuel Canister 230g", 9), ("Insulated Mug", 25)],
    ("Clothing", "Jackets"): [("Storm Shell Jacket", 279), ("Puffer Down Jacket", 249), ("Fleece Midlayer", 99), ("Wind Shell", 129)],
    ("Clothing", "Base Layers"): [("Merino Crew Top", 89), ("Merino Leggings", 79), ("Tech Tee", 39), ("Sun Hoodie", 59)],
    ("Footwear", "Hiking Boots"): [("Ridgeline Mid GTX", 229), ("Trek Leather Boot", 259), ("Approach Shoe", 169)],
    ("Footwear", "Trail Runners"): [("Swift Trail Runner", 159), ("Grip Trail Runner", 179), ("Recovery Sandal", 59)],
    ("Packs", "Daypacks"): [("Daylite 22L", 89), ("Summit 30L", 129), ("Hydration Pack 12L", 99)],
    ("Packs", "Backpacking"): [("Expedition 65L", 319), ("Trek 50L", 249), ("Rain Cover", 29)],
    ("Electronics", "Navigation"): [("GPS Handheld X2", 399), ("Satellite Messenger", 349), ("Headlamp 400lm", 49), ("Solar Power Bank", 79)],
}
COST_RATIO = {"Camping": 0.52, "Clothing": 0.45, "Footwear": 0.55, "Packs": 0.48, "Electronics": 0.68}

products = []
sku_n = 1000
for (cat, sub), items in CATALOG.items():
    for name, price in items:
        sku_n += 1
        cost = round(price * COST_RATIO[cat] * rng.uniform(0.92, 1.08), 2)
        launch = START - timedelta(days=int(rng.integers(30, 900)))
        if name in ("Summit Ultralight Tent", "Satellite Messenger", "Grip Trail Runner"):
            launch = date(2025, 3, 1)  # new launches in year 2
        products.append({"sku": f"SKU-{sku_n}", "product_name": name, "category": cat, "subcategory": sub,
                         "unit_cost": cost, "list_price": price, "launch_date": launch.isoformat()})

# --- customers -------------------------------------------------------------
COUNTRIES = [("United States", "North America", 0.34), ("Canada", "North America", 0.09), ("United Kingdom", "Europe", 0.13),
             ("Germany", "Europe", 0.11), ("France", "Europe", 0.06), ("Australia", "Asia Pacific", 0.12),
             ("New Zealand", "Asia Pacific", 0.04), ("Japan", "Asia Pacific", 0.11)]
SEGMENTS = [("Consumer", 0.78), ("Outdoor Pro", 0.15), ("Club & Wholesale", 0.07)]

customers = []
for i in range(1, 9001):
    c = COUNTRIES[rng.choice(len(COUNTRIES), p=[x[2] for x in COUNTRIES])]
    s = SEGMENTS[rng.choice(len(SEGMENTS), p=[x[1] for x in SEGMENTS])]
    signup = START + timedelta(days=int(rng.integers(-500, (END - START).days - 30)))
    customers.append({"customer_id": f"C{i:05d}", "signup_date": signup.isoformat(), "country": c[0],
                      "region": c[1], "segment": s[0]})

customers_by_signup = sorted(customers, key=lambda c: c["signup_date"])
signup_dates = [c["signup_date"] for c in customers_by_signup]

# --- orders + lines ----------------------------------------------------------
def season(d: date) -> float:
    m = d.month
    base = {1: 0.75, 2: 0.7, 3: 0.85, 4: 0.95, 5: 1.05, 6: 1.15, 7: 1.2, 8: 1.1, 9: 0.95, 10: 0.95, 11: 1.35, 12: 1.55}[m]
    growth = 1.0 if d.year == 2024 else 1.17
    weekend = 1.12 if d.weekday() >= 5 else 1.0
    return base * growth * weekend

STORES = ["ONLINE", "SYD01", "LDN01", "DEN01", "BER01"]
CHANNEL_LABELS = {"Online": ["Online", "online", "ONLINE ", "Web"], "Retail Store": ["Store", "store", "Retail"],
                  "Marketplace": ["Marketplace", "Amazon MP", "marketplace"]}
cat_weight = {"Camping": 1.0, "Clothing": 1.3, "Footwear": 0.9, "Packs": 0.8, "Electronics": 0.5}

orders, lines, returns = [], [], []
order_n = 500000
d = START
while d <= END:
    n_orders = int(rng.poisson(34 * season(d)))
    for _ in range(n_orders):
        order_n += 1
        eligible = bisect.bisect_right(signup_dates, d.isoformat())  # only customers already signed up
        cust = customers_by_signup[int(rng.integers(0, eligible))]
        channel = rng.choice(["Online", "Retail Store", "Marketplace"], p=[0.58, 0.27, 0.15])
        if d.year == 2025 and channel == "Online" and rng.random() < 0.15:
            channel = "Marketplace"  # marketplace takes share in 2025
        store = "ONLINE" if channel != "Retail Store" else str(rng.choice(STORES[1:]))
        status = "Cancelled" if rng.random() < 0.025 else "Completed"
        # mixed date formats from two source systems
        od = d.isoformat() if rng.random() < 0.8 else d.strftime("%d/%m/%Y")
        orders.append({"order_id": f"SO{order_n}", "order_date": od, "customer_id": cust["customer_id"],
                       "channel": random.choice(CHANNEL_LABELS[str(channel)]), "store_code": store, "status": status})
        avail = [p for p in products if date.fromisoformat(p["launch_date"]) <= d]
        w = np.array([cat_weight[p["category"]] * (0.6 if p["category"] == "Electronics" and d.year == 2025 else 1.0) for p in avail])
        n_lines = int(min(5, 1 + rng.poisson(0.8)))
        picks = rng.choice(len(avail), size=n_lines, replace=False, p=w / w.sum())
        for ln, pi in enumerate(picks, start=1):
            p = avail[pi]
            qty = int(1 + rng.poisson(0.35))
            if p["subcategory"] in ("Cooking",) and p["list_price"] < 15:
                qty += int(rng.integers(1, 4))
            disc = float(rng.choice([0, 0, 0, 0.1, 0.15, 0.2])) if d.month in (11, 12, 1) else float(rng.choice([0, 0, 0, 0, 0.1]))
            if cust["segment"] == "Club & Wholesale":
                disc = max(disc, 0.18)
                qty += int(rng.integers(1, 5))
            if rng.random() < 0.002:
                qty = -qty  # bad rows from the POS system
            lines.append({"order_id": f"SO{order_n}", "line_no": ln, "sku": p["sku"], "qty": qty,
                          "unit_price": p["list_price"], "discount_pct": disc})
            r_rate = {"Footwear": 0.11, "Clothing": 0.07}.get(p["category"], 0.03)
            if status == "Completed" and qty > 0 and rng.random() < r_rate:
                rd = d + timedelta(days=int(rng.integers(3, 30)))
                if rd <= END:
                    returns.append({"order_id": f"SO{order_n}", "sku": p["sku"], "return_date": rd.isoformat(),
                                    "qty": 1, "reason": str(rng.choice(["Wrong size", "Changed mind", "Defective", "Not as described"],
                                                                     p=[0.45, 0.3, 0.15, 0.1] if p["category"] == "Footwear" else [0.15, 0.45, 0.25, 0.15]))})
    d += timedelta(days=1)

# duplicate ~0.5% of order rows (re-sent export batches)
dups = [dict(o) for o in random.sample(orders, k=len(orders) // 200)]
orders.extend(dups)
random.shuffle(orders)

# --- write -----------------------------------------------------------------
OUT.mkdir(parents=True, exist_ok=True)
def write_csv(name, rows):
    with open(OUT / name, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)

write_csv("products.csv", products)
write_csv("customers.csv", customers)
write_csv("orders.csv", orders)
write_csv("returns.csv", returns)
with open(OUT / "order_lines.jsonl", "w") as f:
    for ln in lines:
        f.write(json.dumps(ln) + "\n")

print(f"products={len(products)} customers={len(customers)} orders={len(orders)} lines={len(lines)} returns={len(returns)}")
