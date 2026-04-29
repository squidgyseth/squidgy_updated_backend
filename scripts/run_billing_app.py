"""
Minimal FastAPI app that mounts ONLY the billing router for local testing.
Avoids loading the full main.py (which has heavy deps like Playwright).

Run:
    cd squidgy_updated_backend
    source .venv-billing/bin/activate
    python scripts/run_billing_app.py
    # serves on http://localhost:8000
"""

import os
import sys
import logging
from pathlib import Path
from dotenv import load_dotenv

# Load .env BEFORE importing routes/billing (which reads env at import time)
ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
sys.path.insert(0, str(ROOT))

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from routes.billing import router as billing_router

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

app = FastAPI(title="Squidgy Billing (local test)")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:8080", "http://127.0.0.1:8080"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(billing_router)


@app.get("/")
def root():
    return {"ok": True, "stripe_configured": bool(os.getenv("STRIPE_SECRET_KEY_TEST"))}


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("BILLING_PORT", "8765"))
    uvicorn.run("scripts.run_billing_app:app", host="0.0.0.0", port=port, reload=True)
