# broker-data-provider

Live market data from brokers, published on NATS for any backend.
Broker: Angel One (Upstox next).

```
Broker WS ──► broker-data-provider (Go) ──► NATS ──► your backend
```

## Run

```sh
cp .env.example .env          # fill ANGEL_* and NATS_* passwords
docker compose up -d nats     # NATS on 127.0.0.1:4222, monitor on :8222
go run ./cmd/broker-data-provider
```

Or everything in Docker: `docker compose --profile app up -d`.

| Env | Default | |
|---|---|---|
| `ANGEL_CLIENT_ID`, `ANGEL_MPIN`, `ANGEL_TOTP_SECRET`, `ANGEL_API_KEY` | required | Angel One SmartAPI login |
| `NATS_PROVIDER_PASSWORD`, `NATS_SVAKOSH_PASSWORD` | required | NATS logins, see below |
| `NATS_URL` | `nats://127.0.0.1:4222` | outside Docker: `nats://provider:<password>@127.0.0.1:4222` |
| `DATA_DIR` | `data` | instrument file cache, closing OI |
| `LOG_LEVEL` | `info` | `debug` for more |
| `INDICES` | NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50, INDIAVIX, SENSEX, SENSEX50, BANKEX | |
| `OPTION_UNDERLYINGS` | NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, SENSEX | ATM ± 20 strikes, 2 expiries |

Each trading day at 08:00 IST it logs in again and reloads instruments. On weekends and NSE holidays (`internal/model/calendar.go`) it makes no broker calls: the broker stream stops at midnight and the last session's data keeps being served. Special sessions (Muhurat, Budget day) listed there start automatically; for an unlisted one, restart the service and it streams that day.

## Token

Full standard: [CONTRACT.md](CONTRACT.md).

One id per instrument, the same for every broker:

```
NSE:IDX:NIFTY   NSE:EQ:RELIANCE   NFO:FUT:NIFTY:20261027   NFO:OPT:NIFTY:20261027:25000:CE
```

## NATS contract

| Subject | Kind | Payload |
|---|---|---|
| `md.<EXCH>.<UNDERLYING>` | publish | changed fields only: `{"token","ts",...}` |
| `bar.<EXCH>.<UNDERLYING>` | publish, stored 24 h in stream `BARS` | `{"token","ts","open","high","low","close","volume","oi"}` per minute |
| `snap.<EXCH>.<UNDERLYING>` (or `snap.NSE.>`) | request | full quotes for that subject |
| `ctl.subscribe` | request `{"tokens":[...]}` | stream them for 3 min; ask again to renew |
| `ctl.depth` | request `{"tokens":[...]}` | publish their 5-level book on `depth.<EXCH>.<UNDERLYING>` for 3 min, only when it changes: `{"token","ts","bids":[{"price","qty","orders"}],"asks":[...]}` |
| `ref.search` | request `{"q":"nifty 25000 ce","limit":20}` | instruments |
| `ref.chains` | request `{}` | every option chain: `[{"exchange","underlying","spot"}]` |
| `ref.chain` | request `{"exchange":"NFO","underlying":"NIFTY"}` | spot, expiries, strikes, lot size |
| `ref.instruments` | request `{"tokens":[...]}` | instruments |
| `ref.history` | request `{"token","interval","from","to"}` | candles `[{"ts","open","high","low","close","volume","oi"}]`; interval `1m 3m 5m 10m 15m 30m 1h 1d`; dates `YYYY-MM-DD` or `YYYY-MM-DD HH:MM` IST; `oi` only for F&O |
| KV `meta` key `fii_dii` | read (64 days history) | `[{"date","category","buy","sell","net"}]` |

Every request reply is `{"ok":true,"data":...}` or `{"ok":false,"error":{"code","message"}}`.

Quote fields: `ltp ltq atp volume open high low prev_close oi prev_oi bid bid_qty ask ask_qty total_buy_qty total_sell_qty upper_circuit lower_circuit high_52w low_52w`. Prices in rupees, `ts` in unix ms.

Start-up for a consumer: subscribe `md.…` first, then request `snap.…`, and keep the newer value per field.

## Who can read what

Each backend has its own NATS login in `nats.conf`:

- `provider` publishes market data and answers requests.
- `svakosh` reads market data and sends requests; it cannot publish prices or change streams.

To add a backend, copy the `svakosh` block with a new user and password env var, narrow `subscribe` if it needs less (e.g. `md.NSE.>` for equity only), add the env var to `docker-compose.yml`, and restart NATS.

## Logs

JSON lines. One `health` line per minute: sockets, tokens, messages per second. Errors say what failed and why.
