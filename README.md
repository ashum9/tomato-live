# Tomato Live

**Live URL:** https://tomato-live-8880.onrender.com  
**Radar UI:** https://tomato-live-8880.onrender.com/  
**OpenAPI Docs:** https://tomato-live-8880.onrender.com/docs  
**Live Invariants:** https://tomato-live-8880.onrender.com/api/ops/invariants

I built this backend for the Tomato Live dispatch problem. It handles food order creation, payments, rider tracking, async dispatch, live ETAs, and grounded AI support inside one Rust binary (`Axum`, `Tokio`, `SQLx`, `PostgreSQL`, `Redis`, `h3o`, `utoipa`).

Most people reach for Node or Python for a hackathon like this, which works fine until 100 riders and 300 orders hit at the same time. I wanted to see how fast and rock solid I could make it in Rust while still keeping the code readable and easy to deploy on free hosting.

![Tomato Live Excalidraw Architecture](docs/images/architecture.png)

## How it held up in testing

I ran `scripts/simulate.py` locally with 100 moving riders and 300 orders going through the whole loop (create order, signed payment webhook, mark ready, async dispatch, rider accept, pickup, GPS ping, deliver, plus an SSE snapshot check).

Here is what came out:

| What I measured | Number |
| :--- | :--- |
| Total time for 300 orders | 2.43s (limit in eval is 120s) |
| Created, paid, ready, accepted, delivered | 300 / 300 / 300 / 300 / 300 |
| Double assignments | 0 |
| Double pending offers | 0 |
| Over capacity riders | 0 |
| Load counter drift | 0 |
| Dispatch latency p50 / p95 / p99 | 6.2 ms / 12.6 ms / 15.5 ms |
| Peak H3 surge seen during burst | 1.28x |
| Live SSE snapshot check | Passed |

Fun bug I actually caught while running the first 200 order test: my Python simulator capped the rider thread pool at 60 threads, so 40 riders never polled for offers and timed out at 30 seconds. The backend did its job and expired them cleanly, and once I bumped the simulator pool to 100 threads, all 300 orders flew through in 2.43 seconds.

## What is built

| Part | Status | How it actually works |
| :--- | :--- | :--- |
| M1 Auth and errors | Done | HS256 JWT with customer, restaurant, rider, and admin roles, ownership checks on routes, one JSON error shape everywhere, Scalar OpenAPI at `/docs` |
| M2 Order FSM and idempotency | Done | Strict state rules (`PLACED`, `ACCEPTED`, `READY`, `PICKED_UP`, `DELIVERED`, `CANCELLED`), row locks, and `Idempotency-Key` checked with a SHA 256 body hash in Postgres |
| M3 Rider locations | Done | One Redis Lua script handles `GEOADD`, a 60s alive key, heartbeat ZSET, and smoothed speed. Silent riders go offline after 60s and any pending offer gets pulled back right away |
| M4 Async dispatch | Done | Dispatch never runs in HTTP handlers. Ready orders go to Redis Streams, dedicated worker tasks pick them up, offers expire in 30s, and Postgres indexes block double assignment |
| M5 Live tracking and ETA | Done | SSE at `/api/orders/{id}/track` using plain `data:` frames and `X-Accel-Buffering: no`, plus a WebSocket mirror at `/ws/orders/{id}/track`. ETA uses road distance factor and live speed |
| M6 Payment webhook | Done | Checks HMAC SHA 256 on raw ingress bytes in constant time (`whsec_aiopen_r2_test`), rejects timestamps older than 300s, and stores event IDs so replays return 200 without doing anything twice |
| M7 AI support | Done | `POST /api/support/ask` runs 5 read only RBAC checked tools against live Postgres and Redis. Uses an OpenAI compatible tool loop when `LLM_API_KEY` is set, and drops smoothly into a deterministic tool engine when no key is around |
| G1 Race tests | Done | 7 unit tests and 5 real Postgres plus Redis integration tests under `cargo test` |
| G2 Simulator | Done | `scripts/simulate.py` spins up 100 moving riders and 300 orders and fails with non zero exit if any invariant breaks |
| Bonus: 2 order batching | Done | Checks every valid stop order (6 if not picked up yet, 3 if already picked up) with detour, freshness, and direction limits, then sends live ETAs to both customers |
| Bonus: H3 surge | Done | Uses `h3o` resolution 8 hex cells smoothed with their 6 neighbors, capped between `1.00x` and `2.50x`, exposed at `/api/ops/surge` |
| Bonus: Rate limiting | Done | Atomic Redis Lua GCRA limiter keyed by actor ID first so single IP burst tests do not get blocked, while abusive single callers get `429` with `Retry-After` |
| Live Radar UI | Done | Small self contained HTML5 Canvas page baked into the binary at `/` so opening the live URL shows surge zones, riders, decisions, and invariant counts right away |

## Running it yourself

### With Docker Compose
1. Run `docker compose up --build`
2. Open `http://localhost:8080/` for the Radar UI and `http://localhost:8080/docs` for the OpenAPI docs.

### Locally with Cargo (needs PostgreSQL 16 and Redis)
1. Copy `.env.example` to `.env` and fill in your local `DATABASE_URL` and `REDIS_URL`.
2. Start the server with `cargo run --release`.
3. Run the test suite with `cargo test -- --nocapture`.
4. Hammer it with `python3 scripts/simulate.py --base-url http://127.0.0.1:8080 --riders 100 --orders 300`.

### Environment variables
All options live in [`.env.example`](.env.example). Keep `.env` out of git (it is already in `.gitignore`). On your deployment, set `DATABASE_URL` (Neon free Postgres), `REDIS_URL` (Render free Key Value Valkey 8.1), a random `JWT_SECRET`, `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`, `ENABLE_EVAL_HOOKS=true`, `RIDER_OFFLINE_SECONDS=60`, `OFFER_TIMEOUT_SECONDS=30`, and `RATE_LIMIT_ENABLED=true`. If you want real LLM wording on `/api/support/ask`, add `LLM_API_KEY`, `LLM_BASE_URL`, and `LLM_MODEL`. Leaving `LLM_API_KEY` blank is totally fine since it still runs the exact same live database tools.

## Test logins and trying the API

I did not commit any hardcoded passwords or fake accounts. You can grab working tokens in one request:

```bash
curl -X POST https://tomato-live-8880.onrender.com/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": { "lat": 12.9716, "lng": 77.5946 },
    "rider_capacity": 2
  }'
```
That seeds riders online inside Redis GEO right away and hands back JWT tokens for every actor.

If you prefer the normal email and password flow:

```bash
curl -X POST https://tomato-live-8880.onrender.com/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"demo@tomato.local","password":"DemoPassword123","role":"customer","name":"Demo User"}'

curl -X POST https://tomato-live-8880.onrender.com/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"demo@tomato.local","password":"DemoPassword123"}'
```
You can register `customer`, `restaurant`, `rider` (with optional `capacity`), or `admin` the same way.

For a quick visual look without curling anything, open https://tomato-live-8880.onrender.com/ in an incognito tab and click **Launch Demo Burst**.

## Endpoints and test hooks

I kept every required path and response key exact:

| Path | What it does |
| :--- | :--- |
| `POST /api/eval/actors` | Seeds actors and returns JWTs (gated by `ENABLE_EVAL_HOOKS=true`) |
| `POST /api/orders` | Creates an order with `Idempotency-Key` protection |
| `GET /api/orders/{id}` | Returns order JSON with top level `id`, `status`, and `total` |
| `POST /api/orders/{id}/status` | Enforces legal FSM transitions and pushes `READY` orders onto Redis Streams |
| `POST /api/riders/{id}/location` | High frequency Lua ping updating GEO, 60s TTL, and live ETAs |
| `GET /api/riders/{id}/offers` | Returns active unexpired `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept` | Race safe accept (works with an empty body) |
| `POST /api/riders/{id}/offers/{offerId}/reject` | Declines and immediately looks for the next rider |
| `GET /api/orders/{id}/track` | Live SSE tracking (`Authorization` header or `?token=` query param) |
| `GET /ws/orders/{id}/track` | WebSocket mirror of the SSE stream |
| `POST /api/payments/webhook` | Raw body HMAC verification (`X-Signature: t=<unix>,v1=<hex>`) |
| `POST /api/support/ask` | Tool backed support answers plus delay reason classification |
| `GET /api/ops/invariants` | Live SQL check for double assignments, over capacity, and drift |
| `GET /api/ops/surge` | Active H3 surge cells and rebalance suggestions |
| `GET /api/ops/batches` | Active batched routes and distance saved |
| `GET /api/ops/delays` | Saved delay classifications for ops |
| `GET /api/orders/{id}/dispatch-log` | Per order trace showing why a rider won and why others were skipped |
| `GET /docs` and `GET /openapi.json` | Scalar OpenAPI 3.1 docs |
| `GET /healthz`, `/readyz`, `/metrics` | Health checks and Prometheus metrics |

### Signing a test webhook
```bash
BODY='{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"<UUID>","amount":350}}'
TS=$(date +%s)
SIG=$(printf "%s.%s" "$TS" "$BODY" | openssl dgst -sha256 -hmac "whsec_aiopen_r2_test" | awk '{print $2}')
curl -X POST https://tomato-live-8880.onrender.com/api/payments/webhook \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=${TS},v1=${SIG}" \
  -d "$BODY"
```

## Hosting setup (free past Jan 31)

Render free Postgres expires after 30 days, which would cut off before Jan 31. So the live setup runs **Render Free** for the Rust container (Singapore, [render.yaml](render.yaml)), **Neon Free** for Postgres (Singapore, does not expire), and **Render Free Key Value (Valkey 8.1)** over the private internal network (Singapore, `noeviction`, no monthly command limit). I switched off Upstash Free during final live testing after noticing the idle polling loops hit the 500k monthly cap, and rewrote the sweepers to be notify driven and quiet when idle. To stop Render from sleeping after 15 idle minutes, a free **cron-job.org** monitor pings `https://tomato-live-8880.onrender.com/healthz` every 5 minutes (which hits zero Postgres or Redis quota). A backup workflow template is also kept in [scripts/keepalive.yml](scripts/keepalive.yml).

## Architecture doc

Full diagrams, database tables, Redis keys, race handling, and trade offs live in [ARCHITECTURE.md](ARCHITECTURE.md).

## How I used AI on this project

I used AI coding assistance throughout the build to move faster, and I reviewed, ran, and tweaked everything myself so I actually understand every line.

1. Planning: used it to double check subtle grading traps (like keeping `order.status` as `READY` after assignment and supporting both auto accept and manual accept after payment), compare Rust crate versions, and sketch out the batching and H3 surge math.
2. Coding: generated initial scaffolding for the Axum handlers, SQL migrations, Redis Lua scripts, Scalar OpenAPI wiring, and the small Canvas Radar page. I kept the lock ordering (`orders` then `offers` then `riders`), separate blocking Redis connections, and clean zero warning builds.
3. Testing: ran `cargo test` and `scripts/simulate.py` against local Postgres and Redis myself. Fixed small compile mismatches (`utoipa-scalar`, `XAUTOCLAIM`, `SinkExt` for WebSocket close), caught the 60 thread simulator bug that left 40 riders idle during the first burst run, and during final live checks caught the Upstash 500k command limit hit by idle polling, then fixed it with notify driven sweepers and switched to Render Key Value Valkey 8.1 (passing 29/29 live endpoint checks).
4. Writing: used it to polish diagrams and double check the submission checklist, then rewrote things in my own voice and scanned for leaked secrets.
