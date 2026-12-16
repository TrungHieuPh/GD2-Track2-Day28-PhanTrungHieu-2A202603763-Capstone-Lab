#!/usr/bin/env python3
"""Idempotently create S3 buckets (lake, artifacts, langfuse) using pure stdlib AWS SigV4."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import os
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000").rstrip("/")
ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
REGION = os.environ.get("S3_REGION", "us-east-1")
BUCKETS = ["lake", "artifacts", "langfuse"]


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret: str, datestamp: str, region: str, service: str) -> bytes:
    k_date = _sign(("AWS4" + secret).encode("utf-8"), datestamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, service)
    return _sign(k_service, "aws4_request")


def s3_request(method: str, bucket: str) -> tuple[int, str]:
    parsed = urlparse(ENDPOINT)
    host = parsed.netloc
    canonical_uri = f"/{bucket}"
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [method, canonical_uri, "", canonical_headers, signed_headers, payload_hash]
    )

    credential_scope = f"{datestamp}/{REGION}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )
    signature = hmac.new(
        _signing_key(SECRET_KEY, datestamp, REGION, "s3"),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    auth = (
        f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    req = urllib.request.Request(
        f"{ENDPOINT}{canonical_uri}",
        method=method,
        headers={
            "Host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": auth,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")


def wait_live(timeout_sec: int = 60) -> None:
    deadline = time.time() + timeout_sec
    url = f"{ENDPOINT}/minio/health/live"
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                if resp.status == 200:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"MinIO did not become live at {url} within {timeout_sec}s")


def main() -> int:
    wait_live()
    for bucket in BUCKETS:
        status, body = s3_request("PUT", bucket)
        if status in (200, 204):
            print(f"[minio-init] Created bucket: {bucket}")
        elif status == 409 and (
            "BucketAlreadyOwnedByYou" in body or "BucketAlreadyExists" in body
        ):
            print(f"[minio-init] Bucket already exists: {bucket}")
        else:
            print(f"[minio-init] ERROR creating {bucket}: HTTP {status} {body}", file=sys.stderr)
            return 1

        head_status, _ = s3_request("HEAD", bucket)
        if head_status != 200:
            print(f"[minio-init] ERROR verifying {bucket}: HEAD HTTP {head_status}", file=sys.stderr)
            return 1

    print(f"[minio-init] Buckets ready: {', '.join(BUCKETS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
