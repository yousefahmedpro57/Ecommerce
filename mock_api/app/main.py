import random
import uuid
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker
from fastapi import FastAPI, Query

app = FastAPI(title="Mock E-Commerce API")
fake = Faker("pt_BR")
Faker.seed(42)
random.seed(42)

N_CUSTOMERS = 50_000
START = datetime(2019, 1, 1)
NOW_FN = datetime.utcnow

# منتجات وبائعين حقيقيين من Olist (مربوطين بالداتا القديمة)
PRODUCTS = pd.read_csv("/data/olist_products_dataset.csv", usecols=["product_id"])[
    "product_id"
].tolist()
SELLERS = pd.read_csv("/data/olist_sellers_dataset.csv", usecols=["seller_id"])[
    "seller_id"
].tolist()
GEO = (
    pd.read_csv(
        "/data/olist_customers_dataset.csv", usecols=["customer_city", "customer_state"]
    )
    .drop_duplicates()
    .values.tolist()
)

STATUSES = ["delivered", "shipped", "processing", "canceled", "approved"]


def make_customer(i):
    city, state = random.choice(GEO)
    updated = START + timedelta(minutes=(i + 1) * 80)  # كل عميل ليه وقت تحديث ثابت
    return {
        "customer_id": f"mock-{i:07d}",
        "name": fake.name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "city": city,
        "state": state,
        "registered_at": (updated - timedelta(days=random.randint(0, 365))).isoformat(),
        "updated_at": updated.isoformat(),
    }


def make_order(i):
    updated = START + timedelta(minutes=i * 40)
    price = round(random.uniform(10, 900), 2)
    row = {
        "order_id": f"mock-ord-{i:08d}",
        "customer_id": f"mock-{random.randint(0, N_CUSTOMERS - 1):07d}",
        "product_id": random.choice(PRODUCTS),
        "seller_id": random.choice(SELLERS),
        "status": random.choice(STATUSES),
        "price": price,
        "freight": round(random.uniform(5, 60), 2),
        "purchase_ts": updated.isoformat(),
        "updated_at": updated.isoformat(),
    }
    # ===== Dirty data (حوالي 5%) =====
    r = random.random()
    if r < 0.01:
        row["price"] = -abs(price)  # سعر سالب
    elif r < 0.02:
        row["customer_id"] = None  # null
    elif r < 0.03:
        row["purchase_ts"] = "not-a-date"  # تاريخ غلط
    elif r < 0.04:
        row["status"] = "DELIVERED "  # قيمة غير موحّدة
    return row


def paginate(builder, total, updated_since, page, limit):
    since = datetime.fromisoformat(updated_since) if updated_since else datetime.min
    items = []
    for i in range(total):
        rec = builder(i)
        if datetime.fromisoformat(rec["updated_at"]) > since:
            items.append(rec)
    start = (page - 1) * limit
    chunk = items[start : start + limit]
    # duplicates متعمدة (1%) داخل الصفحة
    if chunk and random.random() < 0.3:
        chunk.append(dict(chunk[0]))
    return {"page": page, "limit": limit, "total": len(items), "data": chunk}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/customers")
def customers(
    updated_since: str | None = None,
    page: int = Query(1, ge=1),
    limit: int = Query(1000, le=5000),
):
    return paginate(make_customer, N_CUSTOMERS, updated_since, page, limit)


@app.get("/orders")
def orders(
    updated_since: str | None = None,
    page: int = Query(1, ge=1),
    limit: int = Query(1000, le=5000),
):
    return paginate(
        make_order_any, N_CUSTOMERS * 2 + len(NEW_ORDERS), updated_since, page, limit
    )


# ===== أوردرات جديدة للديمو =====
NEW_ORDERS = []


def make_order_any(i):
    base = N_CUSTOMERS * 2
    if i < base:
        return make_order(i)
    return NEW_ORDERS[i - base]


@app.post("/simulate/new-orders")
def simulate(n: int = Query(500, ge=1, le=5000)):
    now = datetime.utcnow()
    start = N_CUSTOMERS * 2 + len(NEW_ORDERS)
    for k in range(n):
        NEW_ORDERS.append(
            {
                "order_id": f"mock-new-{start + k:08d}",
                "customer_id": f"mock-{random.randint(0, N_CUSTOMERS - 1):07d}",
                "product_id": random.choice(PRODUCTS),
                "seller_id": random.choice(SELLERS),
                "status": "approved",
                "price": round(random.uniform(10, 900), 2),
                "freight": round(random.uniform(5, 60), 2),
                "purchase_ts": now.isoformat(),
                "updated_at": now.isoformat(),
            }
        )
    return {"added": n, "total_new": len(NEW_ORDERS)}
