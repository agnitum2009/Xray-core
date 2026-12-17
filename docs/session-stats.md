# Session gauge counters (`sessions>>>`)

## Background

`agnitum2009/3x-ui` `custom/v3.5.0` (commit `58a8f3a8`) displays live active
sessions and persisted peak sessions per client. It samples the Xray stats API
through `internal/xray/sessions.go`:

- `QueryStats(Pattern: "sessions>>>")`
- expected counters:
  - `sessions>>>version` = `1` (protocol sentinel; an unforked core emits none
    and the panel degrades to `—`)
  - `sessions>>>active>>>email` = current admitted proxied links
  - `sessions>>>peak>>>email` = high-water mark since core start

## Finding

The fork's pinned commit `747831e7` (`custom/ag-v26.7.11`) enforced
`sessionLimit` at admission but never registered the `sessions>>>` counters.
On the deployed router binary (`747831e-dirty`, Go 1.26.5, linux/arm64):

```
xray api statsquery -s 127.0.0.1:62789 -pattern "sessions>>>"   -> {}
xray api statsquery -s 127.0.0.1:62789 -pattern "user>>>"       -> traffic counters (OK)
```

and the binary contained no `sessions>>>`/`>>>active`/`>>>peak` strings. So the
panel's new sessions column always degrades to `—` even though the UI and
backend were deployed.

Two panel-side bugs were also found while wiring this protocol:

1. `parseSessionStats` required the version sentinel at `stats[0]`, but
   `QueryStats` returns counters in Go map iteration order.
2. `CollectSessions` sent `Reset_: true`; `QueryStats` resets every matched
   counter via `Set(0)`, which would zero the active gauge every poll (and
   corrupt it with negative values on release). Session counters are gauges,
   not accumulating traffic counters.

## Fix

Xray-core fork:

- `app/dispatcher/session_stats.go`: registers `sessions>>>version=1` at
  dispatcher init; maintains `active`/`peak` gauges per client email on every
  admitted link (`beginSession`), including unlimited (`sessionLimit: 0`)
  clients. Rejected over-limit links are never counted; release is idempotent
  and decrements `active` while preserving `peak`. Gauges are serialized by a
  mutex so concurrent admissions cannot overshoot peak.
- `app/stats/command/command.go`: `GetStats`/`QueryStats` never reset
  `sessions>>>*` gauges even when `Reset_: true` is requested (safe for older
  panel builds).

3x-ui (`custom/v3.5.0`):

- `internal/xray/sessions.go`: query with `Reset_: false` for gauges; locate the
  `sessions>>>version` sentinel anywhere in the response.
- `go.mod`: bump the fork replace pin to this commit.

## Verification

Unit tests:

- `go test ./app/dispatcher ./app/stats/command` — admission/release/peak,
  unlimited client counting, rejected link not counted, gauges survive reset.
- `go test ./internal/xray` — version sentinel at any position; unforked core
  still degrades.

Loopback integration (stock `xray run`, VLESS client with `sessionLimit: 2`):

- 3 concurrent proxied links: 2 admitted, 3rd closed by admission limit;
  `sessions>>>active>>>u1` = 2, `sessions>>>peak>>>u1` = 2, version = 1.
- After links close: active = 0, peak stays 2.
