# morph-governor

A local HTTP governor in front of `api.morphllm.com`. Every agent on the host points its Morph
`baseUrl` at `http://127.0.0.1:8322/v1` and shares one per-model token ledger instead of racing
each other into the same 429s.

## Why

Morph throttles per API key on **calendar-minute windows** of uncached input tokens and output
tokens, publishes the remaining budget in `x-morph-ultra-*` response headers, and answers 429
with `Retry-After`. Verified against the live API on 2026-12-01:

```
x-morph-ultra-uncached-input-limit: 400000
x-morph-ultra-uncached-input-remaining: 399965
x-morph-ultra-uncached-input-burst: ready
x-morph-ultra-uncached-input-burst-remaining: 1200000
x-morph-ultra-output-limit: 70000
x-morph-ultra-output-remaining: 67942
x-ratelimit-reset-requests: 34s
```

omp 19.4.0 parses `retry-after`, `retry-after-ms`, `x-ratelimit-reset-ms` and nothing else; it has
zero references to `x-morph-ultra`. Billing is `input + max_tokens` per request against the minute,
with unused `max_tokens` returned when the request finishes inside that minute. A request that
carries no output cap reserves the model's full 1,048,576-token context.

Ceilings (per key, Ultra plan): Kimi rows 24,290 in / 6,162 out; `morph-dsv41flash*` 400,000 in /
70,000 out. Each has a 3x burst reserve that refills over 30 minutes.

## What it does

- One ledger per model family (`kimi`, `dsv4`), keyed to the calendar minute, shared by all clients.
- A request reserves estimated input + the client's output cap at start. The minute remainder is
  charged first, then the burst reserve, exactly as Morph does. At settle the estimate is replaced
  by actual `usage` and the unused cap is refunded if the request finished in the same minute.
- `max_tokens` / `max_completion_tokens` / `max_output_tokens` are all recognised as the cap; one is
  injected only when the request carries none.
- Server-reported remaining wins over local arithmetic whenever no other request is in flight.
- Upstream 429s are absorbed: `retry-after` is honoured and the request retried internally. A
  `service_overloaded` 429 backs off only that request; a quota 429 holds the whole family.
- Response bytes pass through unmodified, SSE included, while `usage` frames are sniffed for settlement.

## Endpoints

Governed (POST only, for `kimi` and `dsv4` models): `/v1/chat/completions`, `/v1/messages`, `/v1/responses`.
Pass-through: everything else, including `/v1/models` and unrecognized model names.
Control: `GET /__governor/health`, `GET /__governor/status` (per-family budget, burst, hold, last 20 requests).

## Config

| env | default | meaning |
| --- | --- | --- |
| `MORPH_GOVERNOR_HOST` | `127.0.0.1` | listen address |
| `MORPH_GOVERNOR_PORT` | `8322` | listen port |
| `MORPH_UPSTREAM` | `https://api.morphllm.com` | upstream base URL |
| `MORPH_API_KEY` | unset | injected only when the client sent neither `authorization` nor `x-api-key` |
| `MORPH_GOVERNOR_DEFAULT_MAX_TOKENS` | `16384` | cap injected into requests that carry none |
| `MORPH_GOVERNOR_MAX_WAIT_MS` | `600000` | how long a request may queue before a local 429 |
| `MORPH_GOVERNOR_MAX_HOLD_MS` | `20000` | ceiling on a single 429 backoff |
| `MORPH_GOVERNOR_RETRIES` | `4` | upstream attempts per request (quota 429s) |
| `MORPH_GOVERNOR_OVERLOAD_RETRIES` | `3` | attempts allowed for `service_overloaded` |
| `MORPH_GOVERNOR_OVERLOAD_DEADLINE_MS` | `25000` | wall-clock ceiling on overload retries |
| `MORPH_GOVERNOR_INCLUDE_USAGE` | `0` | set `1` to inject `stream_options.include_usage` on `/v1/chat/completions` streams |
| `MORPH_GOVERNOR_LIMITS_JSON` | unset | override the published ceilings per family |
| `MORPH_GOVERNOR_LOG` | `$STATE_DIRECTORY/requests.jsonl` (fallback `$XDG_STATE_HOME/morph-governor` or `$HOME/.local/state/morph-governor`) | one JSON row per request |
| `MORPH_GOVERNOR_WINDOW_MS` | `60000` | window length, for tests only |

## Run

```sh
bun run governor.ts                     # foreground
systemctl --user start morph-governor   # installed unit
curl -sS 127.0.0.1:8322/__governor/status | jq .dsv4
```

The unit binds `0.0.0.0:8322` and reads `%h/.config/morph-governor/env` (mode 0600) for `MORPH_API_KEY`;
clients that send their own `authorization` header do not need it. Install with
`install -m644 systemd/morph-governor.service ~/.config/systemd/user/`, then
`systemctl --user daemon-reload && systemctl --user enable --now morph-governor`.

## Adopt

In the client's Morph provider block, change the URL only:

```yaml
morph:
  baseUrl: http://127.0.0.1:8322/v1
```

omp: `~/.omp/agent/models.yml`. Hermes profiles: `providers.morph.base_url` in each
`profiles/<name>/config.yaml`. The client keeps its own key; the governor forwards it.

## Tests

```sh
bun test
```

Twenty-four cases against `mock.ts`, which reproduces the documented server: minute window, burst
reserve and refill lock, header publication, unused `max_tokens` refund, quota 429 with
`Retry-After`, `service_overloaded` 429, and `usage`-bearing SSE (`/v1/chat/completions`,
`/v1/messages`, `/v1/responses`). Covers cap detection and injection, minute-then-burst admission,
queueing and settle wakeups, fail-fast local 429 on oversized requests, client aborts, 429
absorption and hold preservation, post-settle header resync, stream cancellation and integrity,
passthrough edge cases, startup/state-directory resilience, and JSONL output.

## Limits

- Input cost is estimated as `chars / 4` from the request body, deliberately overcharging prefixes
  Morph serves from cache; corrected by response headers and `usage` once the request completes.
- The published ceilings are a snapshot of the Ultra plan docs. Re-read `param.rs`-style sources
  (docs.morphllm.com/ultra-plan) before trusting them for billing decisions; override with
  `MORPH_GOVERNOR_LIMITS_JSON` if plans change.
- Whether Morph prices `max_completion_tokens` against the minute exactly like `max_tokens` is not
  verified; the governor counts whichever cap the client sent.
- Capacity overload (`service_overloaded`) is upstream state, not budget. It gets its own bounded
  attempt ladder (3 attempts inside 25 s) so a sustained overload surfaces quickly as 429 and lets
  the client's fallback chain take over.