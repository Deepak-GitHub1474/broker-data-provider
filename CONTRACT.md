# broker-data-provider contract

What every backend can rely on, whichever broker the data comes from.
Broker names, ids and field names never appear on NATS.

## Token

`EXCHANGE:KIND:UNDERLYING[:EXPIRY[:STRIKE:TYPE]]`

| Part | Values |
|---|---|
| EXCHANGE | `NSE` `BSE` cash and indices · `NFO` `BFO` derivatives |
| KIND | `IDX` index · `EQ` stock · `FUT` future · `OPT` option |
| UNDERLYING | upper case, no spaces or dots, same name for an index and its F&O (`SENSEX50`, `INDIAVIX`) |
| EXPIRY | `YYYYMMDD` |
| STRIKE | rupees, no trailing zeros (`25000`, `1287.5`) |
| TYPE | `CE` `PE` |

```
NSE:IDX:NIFTY   NSE:EQ:M&M   NFO:FUT:NIFTY:20261027   NFO:OPT:NIFTY:20261027:25000:CE   BFO:OPT:SENSEX:20261029:80000:PE
```

A token never changes for the life of the instrument and never depends on the broker.

## Instrument

```json
{"token":"NFO:OPT:NIFTY:20261027:25000:CE","exchange":"NFO","kind":"OPT","underlying":"NIFTY",
 "symbol":"<broker trading symbol, display only>","expiry":"2026-10-27","strike":25000,
 "option_type":"CE","lot_size":65,"tick_size":0.05}
```

`expiry`, `strike`, `option_type` appear only for F&O. `symbol` is informational; never use it as an id.

## Quote fields

| Field | Unit |
|---|---|
| `ts` | exchange time, unix ms |
| `ltp` `atp` `open` `high` `low` `prev_close` `bid` `ask` `upper_circuit` `lower_circuit` `high_52w` `low_52w` | rupees |
| `ltq` `volume` `bid_qty` `ask_qty` `total_buy_qty` `total_sell_qty` | units |
| `oi` `prev_oi` | contracts' open interest (F&O only) |

Live messages carry `token`, `ts` and only the fields that changed. A field that is missing has not changed (or the broker has no value for it); it is never sent as `0` to mean unknown.

## Subjects

| Subject | Kind |
|---|---|
| `md.<EXCH>.<UNDERLYING>` | live quote changes |
| `bar.<EXCH>.<UNDERLYING>` | 1-minute bars, kept 24 h in stream `BARS` |
| `depth.<EXCH>.<UNDERLYING>` | 5-level book for tokens leased with `ctl.depth` |
| `snap.<EXCH>.<UNDERLYING>` · `snap.<EXCH>.>` | request: full quotes |
| `ctl.subscribe` · `ctl.depth` | request: stream tokens for 3 minutes, ask again to renew |
| `ref.search` · `ref.chains` · `ref.chain` · `ref.instruments` · `ref.history` | request: instruments, chain list, one chain, candles |
| `ref.bars` | request `{"subject":"NFO.NIFTY","prefix":"NFO:OPT:NIFTY:20261020:","interval":5,"minutes":0}`: today's session bars per token (`minutes` > 0 keeps only that many recent minutes) as `[ts, open, high, low, close, volume, oi]`, from the provider's own store (no broker call) |
| KV `meta` key `fii_dii` | daily FII/DII, 64 days history |
| KV `meta` key `avg_volume` | `{"date","volumes":{token: average daily volume over the last 5 sessions}}` for F&O stocks, built once a day |

### `ref.search`

`{"q":"nifty 27 oct 23100 pe","limit":30}`. Words are read as: a number is a strike, also matching strikes it starts as you type (`2300` → 2300 and 23000), or an expiry day next to a month; `CE`/`PE`/`CALL`/`PUT` an option type; `FUT` futures; `JAN`..`DEC` an expiry month; anything else part of the underlying name. Joined words split (`nifty23000ce`) unless they are a real name (`360ONE`), and common phrases map to names (`bank nifty` → BANKNIFTY, `nifty 50` → NIFTY, `sensex 50` → SENSEX50).
Ranking: exact name, then index › stock › future › option, index underlyings before stocks, exact strike before partial, strikes closest to the live price, nearest expiry, CE before PE, live traded value, starts-with over contains. Options take at most a third of the results unless the query asks for options.

Every request reply is `{"ok":true,"data":...}` or `{"ok":false,"error":{"code":"UPPER_SNAKE","message":"plain sentence"}}`.

## How the standard is kept

- Broker modules only report raw facts; `internal/canonical` alone decides names and tokens.
- Broker labels that differ go in `internal/canonical/aliases.go`, one line each.
- `internal/canonical/canonical_test.go` pins known instruments to their tokens; a broker changing its labels fails the tests before any backend sees it.
- Each morning the provider logs an `instrument check` warning for duplicate tokens and for index F&O whose name has no matching index.
