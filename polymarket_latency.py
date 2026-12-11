"""Measure public HTTPS and market WebSocket latency for the Polymarket bot."""

import argparse
import json
import math
import os
import shutil
import statistics
import subprocess
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

import httpx
import websocket

GAMMA = "https://gamma-api.polymarket.com/markets/slug/"
CLOB = "https://clob.polymarket.com"
MARKET_FEED = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
TAIPEI = timezone(timedelta(hours=8), "Asia/Taipei")
RUNS = Path(__file__).resolve().parent / "runs" / "polymarket-latency"
WINDOW = 300
HTTP_TIMEOUT = 4.
CURL_ERRORS = {6: "DNS lookup failed", 7: "connection failed", 28: "request timed out", 35: "TLS handshake failed"}


@dataclass(frozen=True)
class Market:
    condition: str
    assets: dict[str, str]

    @classmethod
    def from_gamma(cls, data, slug):
        condition = data["conditionId"]
        outcomes = data["outcomes"]
        assets = data.get("positionIds") or data["clobTokenIds"]
        outcomes = json.loads(outcomes) if isinstance(outcomes, str) else outcomes
        assets = json.loads(assets) if isinstance(assets, str) else assets
        if (data["slug"] != slug or not isinstance(condition, str) or not condition
                or not isinstance(outcomes, list) or not all(isinstance(name, str) for name in outcomes)
                or sorted(name.lower() for name in outcomes) != ["down", "up"]
                or not isinstance(assets, list) or len(assets) != 2
                or not all(isinstance(asset, (str, int)) and asset for asset in assets)
                or str(assets[0]) == str(assets[1])):
            raise ValueError("Unexpected BTC market metadata")
        return cls(condition, {name.lower(): str(asset) for name, asset in zip(outcomes, assets)})


def packets(raw):
    if raw in {"PING", "PONG"}:
        return []
    if not raw:
        raise ConnectionError("The WebSocket closed")
    payload = json.loads(raw)
    messages = payload if isinstance(payload, list) else [payload]
    if not all(isinstance(item, dict) for item in messages):
        raise ValueError("Unexpected WebSocket message")
    return messages


def event_seconds(event):
    timestamp = event.get("timestamp")
    return None if timestamp is None else float(timestamp) / 1000


def summary(values):
    if not values:
        return {"samples": 0}
    ordered = sorted(values)
    return {"samples": len(ordered), "min_ms": round(ordered[0], 3),
            "median_ms": round(statistics.median(ordered), 3),
            "p95_ms": round(ordered[math.ceil(len(ordered)*.95)-1], 3), "max_ms": round(ordered[-1], 3)}


def curl_sample(command, url):
    result = subprocess.run([command, "--silent", "--show-error", "--connect-timeout", str(HTTP_TIMEOUT),
                             "--max-time", str(HTTP_TIMEOUT), "--output", os.devnull, "--write-out",
                             "%{http_code} %{time_starttransfer} %{time_total}", url],
                            capture_output=True, text=True, timeout=HTTP_TIMEOUT+2)
    if result.returncode:
        return {"error": CURL_ERRORS.get(result.returncode, f"curl exit {result.returncode}")}
    code, head, total = result.stdout.strip().split()
    if not 200 <= int(code) < 300:
        return {"error": f"HTTP {code}"}
    return {"status": int(code), "first_byte_ms": 1_000*float(head), "total_ms": 1_000*float(total)}


def http_probe(url, samples, curl):
    cold, warm, errors = [], [], []
    first = None
    payload = None
    if curl is not None:
        for _ in range(samples):
            try:
                item = curl_sample(curl, url)
            except (OSError, ValueError, subprocess.TimeoutExpired) as error:
                item = {"error": type(error).__name__}
            if "error" in item:
                errors.append(f"cold: {item['error']}")
                if len(errors) >= 2:
                    break
            else:
                cold.append(item)

    with httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False) as client:
        for i in range(samples+1):
            begin = time.perf_counter()
            try:
                with client.stream("GET", url) as response:
                    headers_ms = (time.perf_counter()-begin)*1_000
                    response.raise_for_status()
                    body = response.read()
                sample = {"status": response.status_code, "headers_ms": headers_ms,
                          "total_ms": (time.perf_counter()-begin)*1_000}
            except httpx.HTTPStatusError as error:
                errors.append(f"HTTPS: HTTP {error.response.status_code}")
                break
            except httpx.RequestError as error:
                errors.append(f"HTTPS: {type(error).__name__}")
                break
            if i == 0:
                first = sample
                try:
                    payload = json.loads(body)
                except (ValueError, UnicodeError):
                    pass
            else:
                warm.append(sample)

    return ({"cold_ttfb": summary([v["first_byte_ms"] for v in cold]),
             "cold_total": summary([v["total_ms"] for v in cold]), "warm_headers": summary([v["headers_ms"] for v in warm]),
             "warm_total": summary([v["total_ms"] for v in warm]), "httpx_first": first,
             "errors": errors}, payload)


def websocket_probe(market, event_count, seconds):
    result = {"connection_ms": None, "first_book_ms": None, "ping_pong_ms": None, "event_age": summary([])}
    ages = []
    try:
        began = time.perf_counter()
        with closing(websocket.create_connection(MARKET_FEED, timeout=HTTP_TIMEOUT)) as ws:
            result["connection_ms"] = round((time.perf_counter()-began)*1_000,3)
            sub = time.perf_counter()
            ws.send(json.dumps({"type": "market", "assets_ids": list(market.assets.values()), "custom_feature_enabled": True}))
            ping = time.perf_counter()
            ws.send("PING")
            deadline = sub+seconds
            while time.perf_counter() < deadline:
                ws.settimeout(min(.5,max(.01,deadline-time.perf_counter())))
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                received, wall = time.perf_counter(), time.time()
                if raw == "PONG" and result["ping_pong_ms"] is None:
                    result["ping_pong_ms"] = round((received-ping)*1_000,3)
                for event in packets(raw):
                    if event.get("market") != market.condition:
                        continue
                    kind = event.get("event_type")
                    if kind == "book" and result["first_book_ms"] is None:
                        result["first_book_ms"] = round((received-sub)*1_000,3)
                    if kind == "price_change" and len(ages) < event_count:
                        stamp = event_seconds(event)
                        if stamp is not None and math.isfinite(stamp):
                            ages.append((wall-stamp)*1_000)
                if len(ages) >= event_count and result["ping_pong_ms"] is not None and result["first_book_ms"] is not None:
                    break
    except (OSError, websocket.WebSocketException, ValueError, TypeError) as error:
        result["error"] = type(error).__name__
    result["event_age"] = summary(ages)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=8, help="HTTPS samples per endpoint")
    parser.add_argument("--ws-events", type=int, default=30, help="Price events to sample")
    parser.add_argument("--ws-seconds", type=float, default=8., help="Time limit for the WebSocket sample")
    args = parser.parse_args(argv)
    if not 1 <= args.samples <= 100 or not 1 <= args.ws_events <= 1000 or not 0 < args.ws_seconds <= 60:
        parser.error("Choose 1–100 HTTPS samples, 1–1000 WebSocket events and up to 60 WebSocket seconds")
    curl = shutil.which("curl.exe") or shutil.which("curl")
    start = int(time.time()) // WINDOW * WINDOW
    slug = f"btc-updown-5m-{start}"
    gamma, payload = http_probe(GAMMA+slug,args.samples,curl)
    clob, _ = http_probe(CLOB,args.samples,curl)
    market = None
    if isinstance(payload, dict):
        try:
            market = Market.from_gamma(payload, slug)
        except (ValueError, TypeError, KeyError):
            pass
    results = {"market": slug, "http": {"gamma_discovery": gamma, "clob_root": clob}, "websocket": None}
    if market is not None:
        book, _ = http_probe(CLOB+"/book?"+urlencode({"token_id":market.assets["up"]}),args.samples,curl)
        results["http"]["clob_order_book"] = book
        results["websocket"] = websocket_probe(market,args.ws_events,args.ws_seconds)
    else:
        results["market_error"] = "Current BTC market could not be discovered"
    results["timestamp_taipei"] = datetime.now(TAIPEI).isoformat()
    RUNS.mkdir(parents=True,exist_ok=True)
    path = RUNS/datetime.now(TAIPEI).strftime("benchmark-%Y%m%d-%H%M%S-%f.json")
    path.write_text(json.dumps(results,indent=2)+"\n",encoding="utf-8")
    successful = False
    for name, endpoint in results["http"].items():
        for key, label in (("cold_ttfb","cold TTFB"),("warm_headers","warm response headers"),("warm_total","warm total")):
            metrics = endpoint[key]
            if metrics["samples"]:
                successful = True
                print(f"{name} | {label} | n={metrics['samples']} | median {metrics['median_ms']:.1f} ms | p95 {metrics['p95_ms']:.1f} ms")
        if (first := endpoint["httpx_first"]) is not None:
            successful = True
            print(f"{name} | first HTTPX response headers {first['headers_ms']:.1f} ms")
        if endpoint["errors"]:
            print(f"{name} | {' | '.join(dict.fromkeys(endpoint['errors']))}")
    ws = results["websocket"]
    if ws is not None:
        for key in ("connection_ms","first_book_ms","ping_pong_ms"):
            if ws[key] is not None:
                successful = True
                print(f"WebSocket | {key} | {ws[key]:.1f} ms")
        if (age := ws["event_age"])["samples"]:
            print(f"WebSocket | price event age | n={age['samples']} | median {age['median_ms']:.1f} ms | "
                  f"p95 {age['p95_ms']:.1f} ms (depends on clock sync)")
        if ws.get("error"):
            print(f"WebSocket | {ws['error']}")
    else:
        print(results["market_error"])
    print(f"Report {path}")
    return 0 if successful else 1


if __name__ == "__main__":
    raise SystemExit(main())
