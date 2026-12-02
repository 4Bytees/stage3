#!/usr/bin/env python3
"""Shared standard-library helpers for cluster verification scripts."""

import csv
import datetime as dt
import json
import pathlib
import time
import urllib.error
import urllib.request
import uuid


ROOT = pathlib.Path(__file__).resolve().parents[1]


def new_run_id():
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return stamp + "-" + uuid.uuid4().hex[:8]


def run_dir(run_id):
    path = ROOT / "docs" / "benchmarks" / "runs" / run_id
    path.mkdir(parents=True, exist_ok=True)
    return path


def request(method, url, payload=None, headers=None, timeout=15):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request_headers = {"Accept": "application/json"}
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=body, headers=request_headers, method=method)
    started = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            status = response.status
            response_headers = dict(response.headers.items())
    except urllib.error.HTTPError as error:
        raw = error.read()
        status = error.code
        response_headers = dict(error.headers.items())
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        return {
            "status": None,
            "headers": {},
            "body": None,
            "error": str(error),
            "latency_ms": (time.monotonic() - started) * 1000.0,
        }
    text = raw.decode("utf-8", errors="replace")
    try:
        response_body = json.loads(text) if text else None
    except json.JSONDecodeError:
        response_body = text
    return {
        "status": status,
        "headers": response_headers,
        "body": response_body,
        "latency_ms": (time.monotonic() - started) * 1000.0,
    }


def header(result, name):
    wanted = name.lower()
    for key, value in result.get("headers", {}).items():
        if key.lower() == wanted:
            return value
    return ""


def load_json(path):
    with open(path, encoding="utf-8") as source:
        return json.load(source)


def write_json(path, value):
    with open(path, "w", encoding="utf-8", newline="\n") as output:
        json.dump(value, output, indent=2, sort_keys=True, default=str)
        output.write("\n")


def write_csv(path, rows, fields):
    with open(path, "w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def base26_slug(number):
    value = max(1, int(number))
    chars = []
    while value:
        value, remainder = divmod(value - 1, 26)
        chars.append(chr(ord("a") + remainder))
    return "".join(reversed(chars))
