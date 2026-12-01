"""
Generator de date pentru proiectul e-commerce ELT.

Intrare : customers.csv (din Mockaroo: customer_id, customer_name, customer_email, minim 150 de randuri)
Iesire  : folderul output/ cu 15 fisiere (5 entitati x 3 zile):
          customers_<data>.csv, products_<data>.csv, orders_<data>.csv,
          order_items_<data>.csv, returns_<data>.csv
Rulare  : python generate_data.py
"""
import numpy as np
import pandas as pd
from pathlib import Path

SEED = 42
rng = np.random.default_rng(SEED)

OUT = Path("output")
OUT.mkdir(exist_ok=True)

DAYS = ["2026-11-01", "2026-11-02", "2026-11-03"]

# ---------------------------------------------------------------------------
# Configurare
# ---------------------------------------------------------------------------
CITY_COUNTRY = {
    "Cluj-Napoca": "Romania", "Bucuresti": "Romania", "Timisoara": "Romania",
    "Iasi": "Romania", "Brasov": "Romania", "Constanta": "Romania", "Sibiu": "Romania",
    "Budapest": "Hungary", "Vienna": "Austria", "Berlin": "Germany",
}
CITIES = list(CITY_COUNTRY)
SEGMENTS = ["Standard", "Premium", "VIP"]
SEGMENT_UP = {"Standard": "Premium", "Premium": "VIP", "VIP": "Premium"}

CHANNELS = ["web", "mobile_app", "marketplace"]
PAYMENTS = ["card", "paypal", "bank_transfer", "cash_on_delivery"]
CHANNEL_VARIANTS = {
    "web": ["WEB", " web", "Web"],
    "mobile_app": ["Mobile App", "MOBILE_APP", "mobile app"],
    "marketplace": ["Marketplace", "MARKETPLACE", "marketplace "],
}
PAYMENT_VARIANTS = {
    "card": ["CARD", "Card ", " card"],
    "paypal": ["PayPal", "PAYPAL"],
    "bank_transfer": ["Bank Transfer", "BANK_TRANSFER"],
    "cash_on_delivery": ["Cash On Delivery", "cash on delivery"],
}
RETURN_REASONS = ["damaged", "wrong_item", "not_as_described", "changed_mind"]

N_ORDERS_PER_DAY = 500
N_RETURNS_PER_DAY = [0, 28, 30]          # ziua 1 nu are retururi (fisier doar cu header)
ORDER_ID_START = [1, 1001, 2001]

# Clienti: cand apar prima data si ce schimbari au (index de zi: 0, 1, 2)
FIRST_SEEN = {**{i: 0 for i in range(1, 121)},
              **{i: 1 for i in range(121, 136)},
              **{i: 2 for i in range(136, 151)}}
CUSTOMER_CHANGES = {
    1: {"city": [5, 12, 23, 34, 45, 56, 67, 78], "segment": [9, 18, 27]},
    2: {"city": [5, 90], "segment": [41]},          # clientul 5 se schimba a doua oara
}
# Proprietati ale clientului, consistente in toate fisierele
NO_EMAIL = [4, 17, 31, 52, 88, 101, 125]
BAD_EMAIL = [13, 29, 60, 77, 95, 140]               # "@" inlocuit cu "(at)"

# Produse: (nume, categorie, brand, pret)
PRODUCTS = [
    ("Wireless Earbuds Pro", "Electronics", "Soundly", 79.90),
    ("Smartphone Case Slim", "Electronics", "Shieldo", 14.50),
    ("Bluetooth Speaker Mini", "Electronics", "Soundly", 39.00),
    ("USB-C Fast Charger 65W", "Electronics", "Voltix", 29.90),
    ("4K Action Camera", "Electronics", "Snapix", 149.00),
    ("Mechanical Keyboard", "Electronics", "Keyra", 89.90),
    ("Cotton T-Shirt Basic", "Fashion", "Northwear", 12.99),
    ("Denim Jacket Classic", "Fashion", "Northwear", 69.90),
    ("Running Sneakers Air", "Sports", "Stridex", 99.00),
    ("Leather Wallet Slim", "Fashion", "Craftly", 34.90),
    ("Wool Scarf Winter", "Fashion", "Craftly", 24.50),
    ("Yoga Mat Pro", "Sports", "Stridex", 29.90),
    ("Adjustable Dumbbell Set", "Sports", "IronPeak", 119.00),
    ("Smart LED Desk Lamp", "Electronics", "Lumio", 45.00),          # 14: devine Home in ziua 2
    ("Non-stick Frying Pan 28cm", "Home", "Cookwell", 32.90),
    ("Ceramic Dinner Set 12 pcs", "Home", "Cookwell", 59.90),
    ("Memory Foam Pillow", "Home", "Sleepwell", 27.90),
    ("Cotton Bed Sheets Set", "Home", "Sleepwell", 44.90),
    ("Robot Vacuum Cleaner", "Home", "Cleanbot", 229.00),
    ("Electric Kettle 1.7L", "Home", "Cookwell", 28.90),
    ("Hiking Backpack 40L", "Sports", "Stridex", 64.90),
    ("Insulated Water Bottle 750ml", "Home", "Aquafit", 19.90),      # 22: devine Sports in ziua 2
    ("Cycling Helmet", "Sports", "IronPeak", 54.90),
    ("Moisturizing Face Cream", "Beauty", "Dermia", 18.90),
    ("Vitamin C Serum", "Beauty", "Dermia", 22.50),
    ("Hair Dryer Ionic", "Beauty", "Glamora", 39.90),
    ("Eau de Parfum 50ml", "Beauty", "Glamora", 59.00),
    ("Electric Toothbrush", "Beauty", "Dermia", 49.90),
    ("Fiction Bestseller Paperback", "Books", "Pagewise", 11.90),
    ("Mediterranean Cookbook", "Books", "Pagewise", 21.90),
    ("Data Engineering Handbook", "Books", "Pagewise", 39.90),
    ("Kids Adventure Book Set", "Books", "Pagewise", 16.50),
    ("Smartwatch Fit", "Electronics", "Voltix", 129.00),
    ("Portable Power Bank 20000mAh", "Electronics", "Voltix", 35.90),
    ("Noise Cancelling Headphones", "Electronics", "Soundly", 199.00),  # 35: nou in ziua 2
    ("Air Fryer 5L", "Home", "Cookwell", 89.90),
    ("Trail Running Shoes", "Sports", "Stridex", 109.00),
    ("Winter Parka", "Fashion", "Northwear", 139.00),                   # 38: nou in ziua 3
    ("Sunscreen SPF50", "Beauty", "Dermia", 15.90),
    ("Strategy Board Game", "Home", "Playhaus", 34.90),
]
PRODUCT_FIRST_SEEN = {**{i: 0 for i in range(1, 35)},
                      **{i: 1 for i in range(35, 38)},
                      **{i: 2 for i in range(38, 41)}}
PRODUCT_CHANGES = {
    1: {"price_factor": {3: 1.15, 8: 0.90, 15: 1.20}, "category": {14: "Home", 22: "Sports"}},
    2: {"price_factor": {9: 0.95}, "category": {}},
}

CUSTOMER_COLS = ["customer_id", "customer_name", "customer_email", "city", "country", "segment"]
PRODUCT_COLS = ["product_id", "product_name", "category", "brand", "list_price"]
ORDER_COLS = ["order_id", "order_date", "customer_id", "channel", "payment_method", "ship_country"]
ITEM_COLS = ["order_id", "line_number", "product_id", "quantity", "unit_price", "discount"]
RETURN_COLS = ["return_id", "return_date", "order_id", "line_number",
               "quantity_returned", "refund_amount", "reason"]


class Picker:
    """Alege indici distincti, fiecare problema pe randuri diferite."""
    def __init__(self, index):
        self.pool = [int(i) for i in rng.permutation(list(index))]

    def take(self, n):
        n = min(n, len(self.pool))
        return [self.pool.pop() for _ in range(n)]


def count(df, frac):
    return max(1, round(len(df) * frac))


def sample_copy(df, n, offset=0):
    n = min(n, len(df))
    return df.iloc[[int(i) for i in rng.choice(len(df), size=n, replace=False)]].copy()


# ---------------------------------------------------------------------------
# Starea master a clientilor si produselor
# ---------------------------------------------------------------------------
def build_initial_customers():
    raw = pd.read_csv("customers.csv", encoding="utf-8", dtype=str)
    raw["customer_id"] = raw["customer_id"].astype(int)
    raw = raw[["customer_id", "customer_name", "customer_email"]]
    raw = raw.sort_values("customer_id").head(150).reset_index(drop=True)
    if len(raw) < 150:
        raise SystemExit("customers.csv trebuie sa aiba cel putin 150 de randuri")

    raw["city"] = rng.choice(CITIES, len(raw))
    raw["segment"] = rng.choice(SEGMENTS, len(raw), p=[0.7, 0.2, 0.1])
    raw["country"] = raw["city"].map(CITY_COUNTRY)

    raw = raw.astype(object)
    raw.loc[raw.customer_id.isin(NO_EMAIL), "customer_email"] = np.nan
    bad = raw.customer_id.isin(BAD_EMAIL)
    raw.loc[bad, "customer_email"] = raw.loc[bad, "customer_email"].map(
        lambda e: str(e).replace("@", "(at)"))
    return raw[CUSTOMER_COLS].set_index("customer_id", drop=False)


def build_initial_products():
    rows = [(i + 1, n, c, b, p) for i, (n, c, b, p) in enumerate(PRODUCTS)]
    return pd.DataFrame(rows, columns=PRODUCT_COLS).astype(object).set_index("product_id", drop=False)


def apply_customer_changes(state, day_idx):
    changed = []
    ch = CUSTOMER_CHANGES.get(day_idx, {})
    for cid in ch.get("city", []):
        old = state.at[cid, "city"]
        new = str(rng.choice([c for c in CITIES if c != old]))
        state.at[cid, "city"] = new
        state.at[cid, "country"] = CITY_COUNTRY[new]
        changed.append(cid)
    for cid in ch.get("segment", []):
        state.at[cid, "segment"] = SEGMENT_UP[state.at[cid, "segment"]]
        changed.append(cid)
    return sorted(set(changed))


def apply_product_changes(state, day_idx):
    changed = []
    ch = PRODUCT_CHANGES.get(day_idx, {})
    for pid, factor in ch.get("price_factor", {}).items():
        state.at[pid, "list_price"] = round(float(state.at[pid, "list_price"]) * factor, 2)
        changed.append(pid)
    for pid, cat in ch.get("category", {}).items():
        state.at[pid, "category"] = cat
        changed.append(pid)
    return sorted(set(changed))


# ---------------------------------------------------------------------------
# Generarea datelor curate ale unei zile
# ---------------------------------------------------------------------------
def gen_orders_and_items(day_idx, date, cust, prod, active_cust, active_prod):
    n = N_ORDERS_PER_DAY
    order_ids = np.arange(ORDER_ID_START[day_idx], ORDER_ID_START[day_idx] + n)
    cust_ids = rng.choice(active_cust, n)
    channel = rng.choice(CHANNELS, n, p=[0.5, 0.3, 0.2])
    payment = rng.choice(PAYMENTS, n, p=[0.55, 0.2, 0.15, 0.1])

    ship = []
    for cid in cust_ids:
        country = cust.at[int(cid), "country"]
        if rng.random() < 0.05:
            country = str(rng.choice([c for c in sorted(set(CITY_COUNTRY.values())) if c != country]))
        ship.append(country)

    orders = pd.DataFrame({
        "order_id": order_ids, "order_date": date, "customer_id": cust_ids,
        "channel": channel, "payment_method": payment, "ship_country": ship,
    })

    lines = []
    for oid in order_ids:
        k = int(rng.integers(1, 5))
        pids = rng.choice(active_prod, size=k, replace=False)
        for ln, pid in enumerate(pids, start=1):
            lines.append((int(oid), ln, int(pid), int(rng.integers(1, 6)),
                          float(prod.at[int(pid), "list_price"]),
                          float(rng.choice([0, 0, 0, 0.05, 0.1, 0.15, 0.2]))))
    items = pd.DataFrame(lines, columns=ITEM_COLS)
    return orders, items


def gen_returns(day_idx, date, all_lines, next_id):
    n = N_RETURNS_PER_DAY[day_idx]
    empty = pd.DataFrame(columns=RETURN_COLS)
    if n == 0:
        return empty, empty, next_id

    pool = all_lines[~all_lines["returned"]]
    chosen = [int(i) for i in rng.choice(pool.index, size=n + 2, replace=False)]
    valid_idx, excess_idx = chosen[:n], chosen[n:]

    def make(idxs, excess):
        nonlocal next_id
        rows = []
        for i in idxs:
            r = all_lines.loc[i]
            qty = int(r["quantity"])
            qret = qty + 3 if excess else int(rng.integers(1, qty + 1))
            refund = round(qret * float(r["unit_price"]) * (1 - float(r["discount"])), 2)
            rows.append((next_id, date, int(r["order_id"]), int(r["line_number"]),
                         qret, refund, str(rng.choice(RETURN_REASONS))))
            next_id += 1
        return pd.DataFrame(rows, columns=RETURN_COLS)

    valid = make(valid_idx, excess=False)
    excess = make(excess_idx, excess=True)
    all_lines.loc[valid_idx, "returned"] = True
    return valid, excess, next_id


# ---------------------------------------------------------------------------
# Probleme de calitate (doar la nivel de rand sau rand suplimentar)
# ---------------------------------------------------------------------------
def dirty_customers(df, day_idx):
    df = df.astype(object).copy()
    p = Picker(df.index)
    i = p.take(count(df, 0.05)); df.loc[i, "customer_name"] = df.loc[i, "customer_name"].map(lambda s: f"  {s}  ")
    i = p.take(count(df, 0.05)); df.loc[i, "city"] = df.loc[i, "city"].map(str.upper)
    i = p.take(count(df, 0.05)); df.loc[i, "city"] = df.loc[i, "city"].map(str.lower)
    i = p.take(count(df, 0.05)); df.loc[i, "segment"] = df.loc[i, "segment"].map(str.lower)
    i = p.take(count(df, 0.03)); df.loc[i, "segment"] = df.loc[i, "segment"].map(str.upper)
    i = p.take(count(df, 0.03)); df.loc[i, "segment"] = df.loc[i, "segment"].map(lambda s: s + " ")
    dups = sample_copy(df, count(df, 0.03))
    nokey = sample_copy(df, 1)
    nokey["customer_id"] = np.nan                                    # rand fara id
    return pd.concat([df, dups, nokey]).reset_index(drop=True)


def dirty_products(df, day_idx):
    df = df.astype(object).copy()
    p = Picker(df.index)
    i = p.take(count(df, 0.10)); df.loc[i, "product_name"] = df.loc[i, "product_name"].map(lambda s: f" {s} ")
    i = p.take(count(df, 0.10)); df.loc[i, "category"] = df.loc[i, "category"].map(str.lower)
    i = p.take(count(df, 0.10)); df.loc[i, "category"] = df.loc[i, "category"].map(str.upper)
    dups = sample_copy(df, count(df, 0.05))
    bogus = pd.DataFrame([(9000 + day_idx, "Bogus Product", "Home", "Nobrand", -5.0)], columns=PRODUCT_COLS)
    return pd.concat([df, dups, bogus.astype(object)]).reset_index(drop=True)


def dirty_orders(df, day_idx, date):
    df = df.astype(object).copy()
    p = Picker(df.index)
    i = p.take(count(df, 0.03))
    df.loc[i, "order_date"] = pd.to_datetime(df.loc[i, "order_date"]).dt.strftime("%d/%m/%Y")
    i = p.take(count(df, 0.15)); df.loc[i, "channel"] = df.loc[i, "channel"].map(lambda v: str(rng.choice(CHANNEL_VARIANTS[v])))
    i = p.take(count(df, 0.15)); df.loc[i, "payment_method"] = df.loc[i, "payment_method"].map(lambda v: str(rng.choice(PAYMENT_VARIANTS[v])))
    dups = sample_copy(df, 5)
    bogus_ids = [90000 + day_idx * 10 + j for j in range(1, 4)]
    bogus = pd.DataFrame({"order_id": bogus_ids, "order_date": date, "customer_id": 99999,
                          "channel": "web", "payment_method": "card", "ship_country": "Romania"})
    return pd.concat([df, dups, bogus.astype(object)]).reset_index(drop=True), bogus_ids


def dirty_items(items, bogus_order_ids, active_prod, day_idx):
    df = items.astype(object).copy()

    # discount lipsa, doar unde valoarea adevarata este 0
    zero = [i for i in df.index if df.at[i, "discount"] == 0]
    sel = [int(i) for i in rng.choice(zero, size=min(15, len(zero)), replace=False)]
    df.loc[sel, "discount"] = np.nan

    extra = []
    maxline = items.groupby("order_id")["line_number"].max()
    targets = [int(o) for o in rng.choice(maxline.index, size=12, replace=False)]
    for k, oid in enumerate(targets):
        ln = int(maxline[oid]) + 1
        pid = int(rng.choice(active_prod))
        if k < 5:
            extra.append((oid, ln, pid, -2, 19.90, 0.0))              # cantitate negativa
        elif k < 8:
            extra.append((oid, ln, pid, 2, 19.90, 1.5))               # discount in afara intervalului
        else:
            extra.append((oid, ln, 99999, 2, 19.90, 0.0))             # produs inexistent
    for j in range(1, 5):                                              # comanda inexistenta in orders
        extra.append((88000 + day_idx * 10 + j, 1, int(rng.choice(active_prod)), 1, 19.90, 0.0))
    for oid in bogus_order_ids:                                        # linii pentru comenzile respinse
        for ln in (1, 2):
            extra.append((oid, ln, int(rng.choice(active_prod)), 1, 19.90, 0.0))

    extra_df = pd.DataFrame(extra, columns=ITEM_COLS).astype(object)
    dups = sample_copy(df, 10)
    return pd.concat([df, dups, extra_df]).reset_index(drop=True)


def dirty_returns(valid, excess, all_lines_prev, day_idx):
    if valid.empty:
        return valid
    df = valid.astype(object).copy()
    p = Picker(df.index)
    i = p.take(2)
    df.loc[i, "return_date"] = pd.to_datetime(df.loc[i, "return_date"]).dt.strftime("%d/%m/%Y")
    dups = sample_copy(df, 2)
    bogus = pd.DataFrame([(70000 + day_idx * 10 + j, valid["return_date"].iloc[0], 77000 + j, 1, 1, 10.0, "damaged")
                          for j in range(1, 3)], columns=RETURN_COLS)   # linie inexistenta
    return pd.concat([df, excess.astype(object), dups, bogus.astype(object)]).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Rulare
# ---------------------------------------------------------------------------
def write(df, name, date):
    df.to_csv(OUT / f"{name}_{date}.csv", index=False, encoding="utf-8")


def main():
    cust = build_initial_customers()
    prod = build_initial_products()
    all_lines = pd.DataFrame(columns=ITEM_COLS + ["order_date", "returned"])
    next_return_id = 1
    summary = []

    for d, date in enumerate(DAYS):
        c_changed = apply_customer_changes(cust, d) if d > 0 else []
        p_changed = apply_product_changes(prod, d) if d > 0 else []

        active_cust = [i for i, f in FIRST_SEEN.items() if f <= d]
        active_prod = [i for i, f in PRODUCT_FIRST_SEEN.items() if f <= d]
        new_cust = [i for i, f in FIRST_SEEN.items() if f == d]
        new_prod = [i for i, f in PRODUCT_FIRST_SEEN.items() if f == d]

        # fisierele master contin clientii/produsele noi sau modificate (ziua 1: toate cele existente)
        c_ids = sorted(set(new_cust) | set(c_changed))
        p_ids = sorted(set(new_prod) | set(p_changed))
        customers_clean = cust.loc[c_ids, CUSTOMER_COLS].reset_index(drop=True)
        products_clean = prod.loc[p_ids, PRODUCT_COLS].reset_index(drop=True)

        orders_clean, items_clean = gen_orders_and_items(d, date, cust, prod, active_cust, active_prod)
        ret_valid, ret_excess, next_return_id = gen_returns(d, date, all_lines, next_return_id)

        orders_dirty, bogus_orders = dirty_orders(orders_clean, d, date)
        write(dirty_customers(customers_clean, d), "customers", date)
        write(dirty_products(products_clean, d), "products", date)
        write(orders_dirty, "orders", date)
        write(dirty_items(items_clean, bogus_orders, active_prod, d), "order_items", date)
        write(dirty_returns(ret_valid, ret_excess, all_lines, d) if not ret_valid.empty
              else pd.DataFrame(columns=RETURN_COLS), "returns", date)

        # liniile zilei devin disponibile pentru retururile zilelor urmatoare
        new_lines = items_clean.merge(orders_clean[["order_id", "order_date"]], on="order_id")
        new_lines["returned"] = False
        all_lines = pd.concat([all_lines, new_lines], ignore_index=True)
        all_lines["returned"] = all_lines["returned"].astype(bool)

        summary.append({
            "date": date,
            "customers_valid": len(customers_clean), "products_valid": len(products_clean),
            "orders_valid": len(orders_clean), "order_items_valid": len(items_clean),
            "returns_valid": len(ret_valid),
            "customers_changed": len(c_changed), "customers_new": len(new_cust),
            "products_changed": len(p_changed), "products_new": len(new_prod),
        })

    print(pd.DataFrame(summary).set_index("date").T.to_string())
    pd.DataFrame(summary).to_csv(OUT / "expected_counts.csv", index=False)
    print("\nGata: fisierele sunt in folderul", OUT.resolve())


if __name__ == "__main__":
    main()
