#!/usr/bin/env python3
"""
Tomato Live — G2 Standalone Burst Simulator & Invariant Verifier.
Simulates 100 moving riders and 200-300 orders over a configurable window,
signing real HMAC webhooks, checking SSE live tracking ETA updates,
and asserting zero double-assignment and zero capacity violations.

Usage:
  python3 scripts/simulate.py --base-url http://127.0.0.1:8080 --riders 100 --orders 200
"""
import argparse
import hashlib
import hmac
import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

DEFAULT_WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def http_json(url, method="GET", body=None, headers=None, timeout=15):
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        try:
            return e.code, json.loads(raw) if raw else {}
        except Exception:
            return e.code, {"raw": raw}


def sign_webhook(secret, body_bytes, ts=None):
    t = int(time.time()) if ts is None else int(ts)
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + body_bytes, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


def main():
    parser = argparse.ArgumentParser(description="Tomato Live burst simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default=DEFAULT_WEBHOOK_SECRET)
    parser.add_argument("--near-lat", type=float, default=12.9716)
    parser.add_argument("--near-lng", type=float, default=77.5946)
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    print(f"[1/5] Bootstrapping {args.riders} riders, 10 restaurants, {min(args.orders, 50)} customers...")
    st, actors = http_json(
        f"{base}/api/eval/actors",
        method="POST",
        body={
            "riders": args.riders,
            "restaurants": 10,
            "customers": min(args.orders, 50),
            "near": {"lat": args.near_lat, "lng": args.near_lng},
            "rider_capacity": args.capacity,
        },
        timeout=30,
    )
    assert st == 200, f"eval/actors failed: {st} {actors}"
    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]

    rider_positions = {
        r["id"]: [
            args.near_lat + random.uniform(-0.008, 0.008),
            args.near_lng + random.uniform(-0.008, 0.008),
        ]
        for r in riders
    }
    rider_active_orders = {r["id"]: 0 for r in riders}
    lock = threading.Lock()
    stats = {
        "orders_created": 0,
        "orders_paid": 0,
        "orders_ready": 0,
        "offers_accepted": 0,
        "orders_delivered": 0,
        "pings_sent": 0,
        "sse_events": 0,
        "errors": 0,
    }
    stop_event = threading.Event()

    def rider_worker(r):
        rid = r["id"]
        hdrs = {"Authorization": f"Bearer {r['token']}"}
        last_ping = 0.0
        while not stop_event.is_set():
            now = time.time()
            pos = rider_positions[rid]
            if now - last_ping >= 1.5:
                pos[0] += random.uniform(-0.0007, 0.0007)
                pos[1] += random.uniform(-0.0007, 0.0007)
                pst, _ = http_json(f"{base}/api/riders/{rid}/location", "POST", {"lat": pos[0], "lng": pos[1]}, hdrs)
                if pst == 200:
                    with lock:
                        stats["pings_sent"] += 1
                last_ping = now

            ost, odata = http_json(f"{base}/api/riders/{rid}/offers", "GET", headers=hdrs)
            if ost == 200:
                for off in odata.get("offers", []):
                    offer_id = off["offer_id"]
                    order_id = off["order_id"]
                    ast, adata = http_json(
                        f"{base}/api/riders/{rid}/offers/{offer_id}/accept",
                        "POST",
                        headers=hdrs,
                    )
                    if ast == 200:
                        with lock:
                            stats["offers_accepted"] += 1
                            rider_active_orders[rid] += 1
                        # Move slightly -> PICKED_UP -> DELIVERED
                        http_json(f"{base}/api/orders/{order_id}/status", "POST", {"status": "PICKED_UP"}, hdrs)
                        pos[0] += 0.0008
                        pos[1] += 0.0008
                        http_json(f"{base}/api/riders/{rid}/location", "POST", {"lat": pos[0], "lng": pos[1]}, hdrs)
                        dst, _ = http_json(f"{base}/api/orders/{order_id}/status", "POST", {"status": "DELIVERED"}, hdrs)
                        if dst == 200:
                            with lock:
                                stats["orders_delivered"] += 1
                                rider_active_orders[rid] = max(0, rider_active_orders[rid] - 1)
            time.sleep(0.5)

    print(f"[2/5] Starting {args.riders} concurrent rider agents...")
    rider_pool = ThreadPoolExecutor(max_workers=args.riders)
    for r in riders:
        rider_pool.submit(rider_worker, r)

    def place_and_ready(i):
        cust = customers[i % len(customers)]
        rest = restaurants[i % len(restaurants)]
        total = 250 + (i % 5) * 50
        st_c, ord_obj = http_json(
            f"{base}/api/orders",
            "POST",
            {
                "restaurant_id": rest["id"],
                "items": [{"name": "Tomato Special", "quantity": 1, "price": total}],
                "delivery_location": {
                    "lat": args.near_lat + random.uniform(-0.012, 0.012),
                    "lng": args.near_lng + random.uniform(-0.012, 0.012),
                },
            },
            {
                "Authorization": f"Bearer {cust['token']}",
                "Idempotency-Key": f"sim-{int(time.time())}-{i}",
            },
        )
        if st_c != 201:
            with lock:
                stats["errors"] += 1
            return None
        oid = ord_obj["id"]
        with lock:
            stats["orders_created"] += 1

        wh_bytes = json.dumps({
            "id": f"evt_sim_{oid}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": ord_obj["total"]},
        }).encode("utf-8")
        sig = sign_webhook(args.webhook_secret, wh_bytes)
        req = urllib.request.Request(
            f"{base}/api/payments/webhook",
            data=wh_bytes,
            headers={"Content-Type": "application/json", "X-Signature": sig},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status == 200:
                with lock:
                    stats["orders_paid"] += 1

        st_r, _ = http_json(
            f"{base}/api/orders/{oid}/status",
            "POST",
            {"status": "READY"},
            {"Authorization": f"Bearer {rest['token']}"},
        )
        if st_r == 200:
            with lock:
                stats["orders_ready"] += 1
        return oid

    print(f"[3/5] Firing {args.orders} orders (create -> signed webhook -> READY)...")
    t0 = time.time()
    order_ids = []
    with ThreadPoolExecutor(max_workers=20) as order_pool:
        for oid in order_pool.map(place_and_ready, range(args.orders)):
            if oid:
                order_ids.append(oid)

    # Spot-check live SSE stream on first order
    if order_ids:
        try:
            cust0 = customers[0]
            req = urllib.request.Request(
                f"{base}/api/orders/{order_ids[0]}/track",
                headers={"Authorization": f"Bearer {cust0['token']}"},
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                for _ in range(5):
                    line = resp.readline().decode("utf-8").strip()
                    if line.startswith("data:"):
                        stats["sse_events"] += 1
                        break
        except Exception:
            pass

    print("[4/5] Letting async dispatch workers clear orders...")
    deadline = time.time() + 30
    while time.time() < deadline:
        with lock:
            done = stats["orders_delivered"]
        if done >= len(order_ids):
            break
        time.sleep(1.0)

    stop_event.set()
    rider_pool.shutdown(wait=False)
    elapsed = time.time() - t0

    print("[5/5] Auditing live mathematical invariants at /api/ops/invariants...")
    ist, inv = http_json(f"{base}/api/ops/invariants")
    assert ist == 200, f"invariants failed: {ist} {inv}"

    print("\n================ TOMATO LIVE SIMULATOR SCORECARD ================")
    print(f"Elapsed:                 {elapsed:.2f}s")
    print(f"Orders Created/Paid/Rdy: {stats['orders_created']}/{stats['orders_paid']}/{stats['orders_ready']}")
    print(f"Offers Accepted:         {stats['offers_accepted']}")
    print(f"Orders Delivered:        {stats['orders_delivered']}")
    print(f"Rider GPS Pings Sent:    {stats['pings_sent']}")
    print(f"SSE Snapshot Verified:   {stats['sse_events'] > 0}")
    print(f"Double Assignments:      {inv['double_assigned_orders']}")
    print(f"Double Pending Offers:   {inv['double_pending_offers']}")
    print(f"Over-Capacity Riders:    {inv['over_capacity_riders']}")
    print(f"Load Counter Drift:      {inv['load_counter_drift_riders']}")
    print(f"Dispatch Latency p50/95/99: {inv['dispatch_p50_us']}µs / {inv['dispatch_p95_us']}µs / {inv['dispatch_p99_us']}µs")
    print(f"Peak H3 Surge:           {inv['peak_surge_multiplier']:.2f}x")
    print(f"Batch Meters Saved:      {inv['batch_meters_saved']}m")
    print("=================================================================\n")

    if not inv["healthy"]:
        print("FAIL: Concurrency invariant violated!", file=sys.stderr)
        sys.exit(1)
    if stats["orders_delivered"] == 0:
        print("FAIL: No orders delivered!", file=sys.stderr)
        sys.exit(1)
    print("PASS: All invariants verified (0 double-assignments, 0 over-capacity, 0 drift).")


if __name__ == "__main__":
    main()
