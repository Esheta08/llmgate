"""
The gateway's keys for the scripts: LLMGATE_API_KEY and LLMGATE_ADMIN_KEY, from the environment or ../.env.

    python3 scripts/gateway_auth.py --url http://localhost:8080   # creates an API key, saves it in .env if there is none
"""
import argparse
import json
import os
import urllib.request
from pathlib import Path

ENV = Path(__file__).resolve().parent.parent / ".env"


def _read(name):
    if os.getenv(name):
        return os.environ[name]
    lines = ENV.read_text().splitlines() if ENV.exists() else []
    return next((l.split("=", 1)[1].strip() for l in lines if l.startswith(name + "=")), "")


def api_key():
    return _read("LLMGATE_API_KEY") or "no-key"


def headers(path="/v1", **extra):
    """Headers for a call: the admin key for /admin, the API key for anything else."""
    key = _read("LLMGATE_ADMIN_KEY") if path.startswith("/admin") else api_key()
    return {"Content-Type": "application/json", "Authorization": "Bearer " + key, **extra}


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8080")
    p.add_argument("--name", default="local-scripts")
    args = p.parse_args()
    if _read("LLMGATE_API_KEY"):
        raise SystemExit("LLMGATE_API_KEY is already set; nothing to do.")
    req = urllib.request.Request(args.url + "/admin/keys", json.dumps({"name": args.name}).encode(), headers("/admin"))
    with urllib.request.urlopen(req, timeout=10) as r:
        key = json.load(r)
    text = ENV.read_text() if ENV.exists() else ""
    ENV.write_text(text + ("" if not text or text.endswith("\n") else "\n") + "LLMGATE_API_KEY=" + key["key"] + "\n")
    print(f"Created {key['id']} and saved it in .env as LLMGATE_API_KEY (no limits: for your own scripts).")
