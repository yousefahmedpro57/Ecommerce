import glob
import json
import os
from datetime import date
import pyodbc
import requests
from azure.storage.blob import BlobServiceClient

conn_str = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
if not conn_str:
    raise RuntimeError("Missing AZURE_STORAGE_CONNECTION_STRING environment variable.")

blob_service = BlobServiceClient.from_connection_string(
    conn_str,
    connection_timeout=300,
    read_timeout=300,
)
day = date.today().isoformat()

for b in ("raw-olist", "raw-api", "raw-fx"):
    container_client = blob_service.get_container_client(b)
    if not container_client.exists():
        container_client.create_container()

def upload_bytes(container_name: str, blob_name: str, data_bytes: bytes, content_type: str | None = None):
    blob_client = blob_service.get_blob_client(container=container_name, blob=f"{day}/{blob_name}")
    blob_client.upload_blob(
        data_bytes,
        overwrite=True,
        content_type=content_type,
        max_concurrency=1,
    )
    print(f"uploaded {container_name}/{day}/{blob_name} ({len(data_bytes)} bytes)")

# 1) Olist CSV files
for f in sorted(glob.glob("data/**/*.csv", recursive=True)):
    fname = os.path.basename(f)
    print(f"uploading raw-olist/{day}/{fname}...")
    with open(f, "rb") as data:
        upload_bytes("raw-olist", fname, data.read(), content_type="text/csv")

# 2) Mock API endpoints
for ep in ("customers", "orders"):
    rows, page = [], 1
    while True:
        resp = requests.get(
            f"http://localhost:8000/{ep}",
            params={"page": page, "limit": 5000},
            timeout=300,
        )
        resp.raise_for_status()
        r = resp.json()
        if not r.get("data"):
            break
        rows.extend(r["data"])
        page += 1
    payload = json.dumps(rows, default=str, ensure_ascii=False).encode("utf-8")
    upload_bytes("raw-api", f"{ep}.json", payload, content_type="application/json")

# 3) FX rates from SQL Server
db = pyodbc.connect(
    "DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost,14330;"
    "DATABASE=ecommerce_dw;UID=sa;PWD=YourStrong@Passw0rd;TrustServerCertificate=yes"
)
cur = db.cursor().execute("SELECT * FROM bronze.fx_rates")
cols = [d[0] for d in cur.description]
fx_payload = json.dumps([dict(zip(cols, row)) for row in cur.fetchall()], default=str, ensure_ascii=False).encode("utf-8")
upload_bytes("raw-fx", "fx_rates.json", fx_payload, content_type="application/json")
