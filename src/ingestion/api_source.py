"""Paginated REST JSON ingestion to Bronze with retries and token redaction."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")


def safe_url(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def page_url(url: str, page_size: int, offset: int) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.update({"limit": str(page_size), "offset": str(offset)})
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))


def fetch_page(url: str, headers: dict[str, str], timeout: int, retries: int) -> list[dict]:
    for attempt in range(retries + 1):
        request = Request(url, headers={"Accept": "application/json", **headers})
        try:
            with urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if isinstance(payload, list):
                rows = payload
            elif isinstance(payload, dict):
                rows = payload.get("records", payload.get("data", []))
            else:
                raise TypeError("API response must be a JSON array or object containing data/records")
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise ValueError("API data/records must be an array of JSON objects")
            return rows
        except HTTPError as exc:
            retryable = exc.code == 429 or 500 <= exc.code < 600
            if not retryable or attempt == retries:
                raise
            retry_after = exc.headers.get("Retry-After")
            delay = float(retry_after) if retry_after and retry_after.isdigit() else min(2**attempt, 8)
            time.sleep(delay)
        except URLError:
            if attempt == retries:
                raise
            time.sleep(min(2**attempt, 8))
    return []


def ingest_api(url: str, entity: str, bronze_root: Path, page_size: int = 1000, token: str = "", timeout: int = 30, retries: int = 4) -> dict:
    if page_size < 1:
        raise ValueError("page_size must be positive")
    if not entity.replace("_", "").replace("-", "").isalnum():
        raise ValueError("entity must contain only letters, numbers, underscores, and hyphens")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ingested_at = datetime.now(UTC)
    ingestion_date = ingested_at.strftime("%Y-%m-%d")
    destination_dir = bronze_root / entity / f"ingest_date={ingestion_date}"
    destination_dir.mkdir(parents=True, exist_ok=True)
    temp = destination_dir / f"api-{entity}.jsonl.tmp"
    digest = hashlib.sha256()
    row_count = 0
    offset = 0
    try:
        with temp.open("w", encoding="utf-8") as handle:
            while True:
                records = fetch_page(page_url(url, page_size, offset), headers, timeout, retries)
                for record in records:
                    payload_line = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
                    envelope = {
                        "_record": record,
                        "_metadata": {
                            "source": "rest_api",
                            "source_url": safe_url(url),
                            "ingested_at": ingested_at.isoformat(timespec="microseconds"),
                            "ingestion_date": ingestion_date,
                            "entity": entity,
                        },
                    }
                    line = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False) + "\n"
                    handle.write(line)
                    digest.update(payload_line.encode("utf-8"))
                    row_count += 1
                if len(records) < page_size:
                    break
                offset += page_size
        checksum = digest.hexdigest()
        target = destination_dir / f"api-{entity}-{checksum[:12]}.jsonl"
        audit_path = bronze_root / "_audit" / "ingestion_audit.jsonl"
        already_ingested = False
        if audit_path.exists():
            with audit_path.open("r", encoding="utf-8") as audit_file:
                for line in audit_file:
                    try:
                        previous = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if previous.get("source") == "rest_api" and previous.get("source_url") == safe_url(url) and previous.get("source_sha256") == checksum and previous.get("status") == "SUCCESS":
                        already_ingested = True
                        break
        if target.exists() or already_ingested:
            temp.unlink(missing_ok=True)
            status = "SKIPPED"
        else:
            temp.replace(target)
            status = "SUCCESS"
    except Exception:
        temp.unlink(missing_ok=True)
        raise
    audit = {
        "source": "rest_api",
        "source_url": safe_url(url),
        "entity": entity,
        "source_sha256": checksum,
        "ingested_at": ingested_at.isoformat(timespec="microseconds"),
        "rows_read": row_count,
        "rows_written": row_count if status == "SUCCESS" else 0,
        "status": status,
        "bronze_path": str(target),
    }
    audit_path.parent.mkdir(parents=True, exist_ok=True)
    with audit_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(audit, separators=(",", ":")) + "\n")
    return audit


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--entity", required=True)
    parser.add_argument("--bronze-root", type=Path, default=Path("data/bronze"))
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--token-env", default="API_BEARER_TOKEN")
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument("--retries", type=int, default=4)
    args = parser.parse_args()
    result = ingest_api(args.url, args.entity, args.bronze_root, args.page_size, os.getenv(args.token_env, ""), args.timeout, args.retries)
    print(f"API ingestion {result['status'].lower()}: {result['rows_written']:,} row(s) → {result['bronze_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
