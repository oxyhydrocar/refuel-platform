# refuel-platform

Fuelling sessions, pricing, payments and settlement for the hydrogen station network.

A car docks at a dispenser, the station opens a session, meters the kilograms
dispensed, and closes it when the nozzle goes back. Card customers are
pre-authorised on dock and captured on finish; fleet customers pay their contracted
rate and are invoiced monthly. Every completed session is settled into a
double-entry ledger and paid out to the station operator, net of the platform fee.

```
dispenser ──► sessions-api ──► pricing
                   │
                   └──► payments ──► card provider
                   │
              Postgres (sessions, payments, outbox, ledger)
                   │
              outbox-relay ──► events stream (Redis) ──► settlement ──► ledger
```

| Service | Path | What it owns |
|---|---|---|
| sessions-api | `services/sessions_api` | Session lifecycle: dock, meter, finish |
| pricing | `services/pricing` | List tariffs, peak surcharges, fleet contract rates |
| payments | `services/payments` | Card authorisations, captures, refunds through `provider_client` |
| outbox-relay | `services/outbox_relay` | Publishes committed outbox rows to the events stream |
| settlement | `services/settlement` | Ledger postings and fleet allowance usage |

Shared code is in `libs/refuel`: money (integer minor units, never floats), the
transactional outbox, the card provider client (idempotency keys, retry budget) and
telemetry (OTLP traces, metrics and logs).

## Running

Everything runs in Kubernetes from `deploy/base` (kustomize). `payments` ships as an
Argo Rollouts canary that asks Codity before each promotion.

```sh
make test                      # unit tests
make image                     # one image for every service; SERVICE picks the process
make deploy                    # kubectl apply -k deploy/base
```

Pricing reads per-station tariff overrides from `config/tariffs.yaml` once at startup. The file is
baked into the image, so a contract change takes effect only after a new image is built and
deployed. An invalid file stops pricing from starting.

Non-production clusters use `tools/provider_sim` in place of the card provider and
`load/loadgen.py` for station traffic (`POST /profile {"name": "normal"|"rush"}` on the loadgen service).
