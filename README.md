# Orders API: a demo workload for the RDS vertical autoscaler

A small orders API on Amazon RDS for PostgreSQL (Multi-AZ), built to be
stressed while [rds-vertical-autoscaler](../rds-vertical-autoscaler) changes
the instance class under it, and to **keep serving through the failover**
that comes with every class change.

```
 loadgen ──HTTP──► orders-api (docker compose, local) ──TLS──► RDS PostgreSQL Multi-AZ
 (reports = CPU)    retries · idempotency · load shedding        ▲
                                                                 │ ModifyDBInstance
 watch.sh ◄── class, AZ, CPU, alarm ──── AWS ◄─── rds-vertical-autoscaler (CPU alarm)
```

What you see in a run:

1. The load generator pushes the database CPU to ~100%.
2. The autoscaler's CPU alarm fires and it requests the next class.
3. RDS resizes the standby, **fails over** to it (about a minute of
   connection errors on the database side) and resizes the old primary.
4. The API retries on fresh connections: the load generator shows a latency
   bump, a few retried requests and a `FAILOVER` line, not an outage. Writes
   are never duplicated.
5. On the bigger class, report latency drops.

## How the API stays up during a failover

| Technique | Why | Where |
|---|---|---|
| Retry only **transient** errors (connection lost, `57P01` admin shutdown, `57P03` starting up, `25006` read-only, `08xxx`), with exponential backoff and jitter | A failover is a burst of these; a syntax error or a statement timeout is not, and retrying it only adds load | `internal/db/retry.go` |
| **Per-attempt timeout** on top of the request budget | After a failover the old primary usually vanishes without closing the socket; without it a request hangs until TCP gives up (minutes) | `db.Retry` |
| **Pool reset** on the first lost connection (at most every 5 s) | Every idle connection points to the old primary; dropping them at once avoids failing once per connection | `db.(*DB).transient` |
| `target_session_attrs=read-write` | Never stay connected to a node that is not the writable primary (stale DNS during the switch) | `.env` written by Terraform |
| TCP keepalives (10 s idle, 3 × 5 s) and short connect timeout (3 s) | Detect dead connections and unreachable endpoints fast | `db.Open` |
| Connection lifetime 5 min, health check every 5 s | No connection outlives a topology change for long | `db.Open` |
| **Idempotency-Key** on `POST /orders` (unique column + `ON CONFLICT DO NOTHING`) | If the connection dies during the commit, nobody knows if the order exists; with the key, retries (by the API or the client) return the first order instead of a duplicate | `api.createOrder` |
| `statement_timeout` per query type (5 s, 20 s for the report) | A slow query is cancelled by the server, never retried, and answered with `504` | `api.salesReport` |
| **Load shedding**: at most N reports at once, `429` + `Retry-After` after 2 s | Heavy reports cannot take every pooled connection from reads and writes | `api.salesReport` |
| Clear status codes: `503` + `Retry-After` (retry), `504` (too slow), `429` (back off), never a raw `500` for database trouble | Clients know what to do | `api.dbError` |
| Liveness (`/healthz`) does not touch the database; readiness (`/readyz`) does | A failover must not get the API restarted by its orchestrator, only taken out of rotation if it lasts | `api.healthz`, `api.readyz` |
| Graceful shutdown: readiness fails first, requests in flight finish | Deploys do not drop requests | `cmd/api` |

## Observability

`make up` (or `make local`) also starts, with docker compose:

| | URL | Shows |
|---|---|---|
| Grafana | http://localhost:3000 (no login) | Dashboard **Orders API: resilience during RDS failover**: requests served, errors seen by clients, database errors absorbed by retries, pool resets, database reachability (background probe every 2 s), which server answers, what the endpoint resolves to through three DNS paths, throughput, latency p50/p99, retries by SQLSTATE, attempts by result, pool connections, report load shedding. `make failover` and `make local-failover` add an annotation. |
| Jaeger | http://localhost:16686 | One trace per request (OpenTelemetry): the HTTP span, one `db.attempt` span per try with the error that made it retry (`57P01`, `57P03`, `connection_lost`...), and the queries. API log lines of requests that needed a retry carry their `trace_id`. |
| Prometheus | http://localhost:9090 | The raw metrics, scraped from `/metrics` every 2 s. |

### Where a failover's DNS delay comes from

After a Multi-AZ failover RDS points the endpoint's name to the new primary,
but clients keep connecting to the old one until their DNS answer changes.
To tell whether that delay is RDS's or of the caches on the way, the API
resolves the endpoint every 2 s through three paths and logs every change
(`endpoint DNS answer changed`) and the `db_dns_answer_info` metric:

| Source | Path |
|---|---|
| `system` | the resolver the API itself connects through: the container's, then the host's, the router's and the ISP's |
| `public` | 1.1.1.1, over TCP |
| `authoritative` | the name servers of the endpoint's zone, found from the root and asked directly over TCP, recursion off: no cache in between |

If `authoritative` changes at the failover and `system` minutes later, the
delay is in the caches between the API and AWS. TCP, not UDP: some routers
and ISPs intercept every UDP query to port 53 and answer it themselves,
whatever the server it was sent to. For a public endpoint the authoritative
answer is only a CNAME (`ec2-a-b-c-d.compute-1.amazonaws.com`): the probe
reads the IP from that name. With `make local` (a container name) only
`system` runs. `DNS_PROBE=off` turns it off, `DNS_PROBE_INTERVAL` (2s) and
`DNS_PROBE_PUBLIC` (`1.1.1.1:53`) tune it.

Without `OTEL_EXPORTER_OTLP_ENDPOINT` the API runs without tracing; the
standard `OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` variables set the
sampling (default: every request).

## Rehearse locally (no AWS)

```bash
make local                                  # PostgreSQL container + API + observability
make load THINK=20ms REPORTS=4 DURATION=5m  # THINK: realistic pace on a local database
make local-failover DOWN=20                 # database down for 20 s, then back
make stop
```

Stopping the container is not a Multi-AZ failover (same address, no DNS
switch), but the API goes through the same path: `57P01` on the open
connections, refused connections and DNS errors while it is down, pool
reset, retries until it is back.

On the infrastructure side, Terraform sets `ignore_changes = [instance_class]`:
without it, the next `terraform apply` would undo the autoscaler's change (the
autoscaler detects that as a conflict and stops scaling the instance for a day).

## Requirements

- AWS account and credentials (`AWS_PROFILE`), permission to create RDS, a
  security group and a DB subnet group in the default VPC
- Terraform >= 1.10, Docker with Compose, AWS CLI v2, `make`, `curl`
- The autoscaler deployed in the same account and region (to see the scaling)

## Run it

```bash
# 1. Database (Multi-AZ, ~15 min to create) + API (first start seeds 2M orders)
AWS_PROFILE=my-profile make up
```

`make infra` writes two files (both git-ignored):

- `.env`: the API connection string;
- `scaler-policy/orders-demo.json`: the autoscaler policy for this database,
  with demo rules (scale up at CPU >= 80% for 10 min or >= 95% for 5 min).

The database accepts connections only from your current public IP
(`allowed_cidr` to change it).

```bash
# 2. Hand the database to the autoscaler
cp scaler-policy/orders-demo.json ../rds-vertical-autoscaler/deploy/terraform/envs/example/policies/
#    in that file set "mode": "automatic"; in terraform.tfvars of the
#    autoscaler add "orders-demo" to modifiable_db_instances; then there:
#    make tf-plan AWS_PROFILE=my-profile && make tf-apply AWS_PROFILE=my-profile
```

```bash
# 3. Two terminals
AWS_PROFILE=my-profile make watch      # class, status, AZ, CPU, autoscaler alarm
make load                              # REPORTS=16 DURATION=40m to change it
```

To see the API through a failover without waiting for the autoscaler, force
one (the same switch of primary a class change does, without the resize):

```bash
AWS_PROFILE=my-profile make failover
```

The load generator prints one line every 5 seconds:

```
         | reports                         | writes                          | reads                           |
time     |    rps   p50   p99  err           |    rps   p50   p99  err           |    rps   p50   p99  err           | database
14:02:05 |    4.2  2.6s  4.9s    0 s3       |   38.0  21ms  60ms    0          |  120.4   9ms  35ms    0          | 172.31.20.14 retries=0 resets=0
...
14:31:40 |    0.4  2.8s 31.0s    0 r5       |    6.2  25ms 19.8s    0 r9       |   20.1  11ms 18.7s    0 r14      | 172.31.20.14 retries=96 resets=2
>>> FAILOVER: the database now answers from 172.31.43.7 (was 172.31.20.14)
14:31:45 |    7.9  1.3s  2.4s    0          |   39.1  19ms  55ms    0          |  124.0   8ms  30ms    0          | 172.31.43.7 retries=96 resets=2
```

(Illustrative.) `err` counts failed requests (5xx, network); `sN` reports shed
with 429; `rN` requests that succeeded only after a retry. `retries` and
`resets` are the API's database counters. The summary at Ctrl-C has the totals.

A failover that lasts longer than the request budget (`REQUEST_TIMEOUT`,
45 s) shows up as `503`s; the writers retry them with the same
Idempotency-Key, so they end up created once (`replayed` in the summary).

```bash
# 4. Clean up: stops the API and deletes the database (and the cost)
AWS_PROFILE=my-profile make destroy
```

Remove the policy from the autoscaler too (and `terraform apply` there), or it
will report the instance as missing.

## API

| Endpoint | |
|---|---|
| `GET /orders/{id}` | one order |
| `POST /orders` | `{"customer_id":1,"product_id":2,"quantity":1}`, header `Idempotency-Key` required; `201` created, `200` + `Idempotent-Replayed: true` on a repeat |
| `GET /reports/sales?days=30` | revenue, p95 and distinct customers by region and category: the expensive query |
| `GET /stats` | request counters, pool and retry counters, and which server answers (address, start time) |
| `GET /healthz`, `GET /readyz` | liveness, readiness |

Every response carries `X-Request-ID` and, for database calls, `X-DB-Attempts`.

Settings (environment, `compose.yaml`): `DB_MAX_CONNS` (30),
`REPORT_CONCURRENCY` (16), `REQUEST_TIMEOUT` (45s), `DB_STATEMENT_TIMEOUT`
(5s), `REPORT_TIMEOUT` (20s), `DB_CONNECT_TIMEOUT` (3s), `SEED_ORDERS`
(2000000), `SEED_CUSTOMERS` (100000), `SEED_PRODUCTS` (1000), `LOG_LEVEL`
(`info`, `debug` logs every request), `DNS_PROBE` (`off` to disable),
`DNS_PROBE_INTERVAL` (2s), `DNS_PROBE_PUBLIC` (`1.1.1.1:53`).

## Cost

Multi-AZ doubles the instance price. Roughly, in us-east-1: `db.m7g.large`
Multi-AZ about US$ 0.35/hour, `xlarge` about 0.70, `2xlarge` about 1.40, plus
50 GiB of gp3 storage (twice, for Multi-AZ). A two-hour demo costs a few
dollars; **run `make destroy` when done**. Check the RDS pricing page for your
region.

## Development

```bash
make test                       # unit tests (retry classification and loop)
go run ./cmd/loadgen -h         # load generator flags
```

Layout: `cmd/api` (server), `cmd/loadgen` (load generator), `internal/db`
(pool, retries, probe, schema and seed), `internal/dnswatch` (the DNS
probe), `internal/api` (handlers),
`internal/obs` (metrics and tracing), `deploy/terraform` (RDS),
`deploy/observability` (Prometheus, Grafana dashboard), `scripts/watch.sh`.
