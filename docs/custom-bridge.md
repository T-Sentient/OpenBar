# Custom data sources: the bridge protocol

[中文](custom-bridge.zh-CN.md)

OpenBar can chart market data it knows nothing about: your broker's API, a vendor you pay for, your own database. You write a small program, a **bridge**, that answers the HTTP requests below. OpenBar connects to it, so nothing in OpenBar has to change, and the bridge can be in any language, on the same computer or on another.

Three GET endpoints are enough. Streams are optional. The protocol is read-only: it carries no orders.

## Try it

Save this as `bridge.py` and run `python3 bridge.py`. It serves [Bitstamp](https://www.bitstamp.net)'s markets with nothing but Python's standard library:

```python
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit
from urllib.request import urlopen

API = "https://www.bitstamp.net/api/v2"
STEP = {"1m": 60, "5m": 300, "1h": 3600, "1d": 86400}


def info(q):
    return {"protocol": 1, "name": "Bitstamp", "intervals": list(STEP), "poll": 5}


def symbols(q):
    with urlopen(API + "/trading-pairs-info/") as r:
        pairs = json.load(r)
    return {"symbols": [{"code": p["url_symbol"], "name": p["name"], "currency": p["name"].split("/")[1],
                         "tick": 10 ** -p["counter_decimals"]} for p in pairs]}


def bars(q):
    url = f"{API}/ohlc/{q['symbol']}/?step={STEP[q['interval']]}&limit={min(int(q['limit']), 1000)}"
    if "end" in q:
        url += f"&end={int(q['end']) // 1000}"
    with urlopen(url) as r:
        rows = json.load(r)["data"]["ohlc"]
    return {"bars": [[int(b["timestamp"]) * 1000] + [float(b[k]) for k in ("open", "high", "low", "close", "volume")] for b in rows]}


class Bridge(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        route = {"/v1/info": info, "/v1/symbols": symbols, "/v1/bars": bars}.get(url.path)
        try:
            code, body = (200, route(dict(parse_qsl(url.query)))) if route else (404, {"error": "no such path"})
        except Exception as e:
            code, body = 502, {"error": str(e)}
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())


ThreadingHTTPServer(("127.0.0.1", 8770), Bridge).serve_forever()
```

Then in OpenBar:

1. Open **Settings › Data source › Custom data sources**, type a short name such as `bitstamp`, and press **Add**.
2. Keep the address `http://127.0.0.1:8770` and press **Test connection**. It goes through the protocol and says what is wrong, if anything.
3. Press **OK**, open the symbol search, and choose the source under **Exchange**.

A symbol is named `@bitstamp:btcusd`: the short name you gave, then the bridge's own code. Charts, drawings, alerts and the watchlist go by that name, so the short name cannot be changed later. The display name can.

## Endpoints

All times are Unix **milliseconds**, UTC. A bar's time is when it **opens**. Answers are JSON.

| Endpoint | Required | Answers |
|---|---|---|
| `GET /v1/info` | yes | What the bridge is and can do |
| `GET /v1/symbols` | yes | Every symbol, or with `"search": true` those matching `?q=` |
| `GET /v1/bars?symbol&interval&end&limit` | yes | Bars opening at or before `end`, oldest first |
| `WS /v1/stream/bars?symbol&interval` | no | The bar being formed |
| `WS /v1/stream/quotes?symbols=A,B` | no | Prices for the watchlist |

### `GET /v1/info`

```json
{
  "protocol": 1,
  "name": "Zerodha Kite",
  "intervals": ["1m", "5m", "15m", "1d"],
  "streams": ["bars", "quotes"],
  "search": false,
  "poll": 5,
  "delay": 0,
  "timezone": "Asia/Kolkata",
  "session_open": "09:15",
  "session_close": "15:30",
  "currency": "INR"
}
```

| Field | Meaning |
|---|---|
| `protocol` | `1`. Required. |
| `name` | What the source shows as until the user types a name of their own. |
| `intervals` | The bar sizes you have. Required. Write `s`, `m`, `h`, `d`, `w`, `M`: `1m`, `1h` (not `60m`), `1d`, `1w`, `1M`. |
| `streams` | Which WebSockets you serve: `bars`, `quotes`. Leave it out for none. |
| `search` | `true` when there are too many symbols to list. Use it above some 20,000. |
| `poll` | Without a stream, how many seconds apart OpenBar asks. 5 unless given, 1 at least. |
| `delay` | How many **minutes** late your prices are, shown on the chart. |
| `timezone`, `session_open`, `session_close` | When the market trades. Give the open and the close together. A close at or before the open is on the next day. Without them, symbols trade around the clock and days begin at midnight UTC. |
| `currency` | Shown beside the source's name. |

OpenBar makes the bar sizes you do not list from those you do: 30 minutes and 4 hours from minutes or hours, days from hours or minutes, weeks and months from days, each counted from the session's open. **List `1d` if you can.** A daily chart made of minutes takes many requests, and the watchlist shows a day's change only with `1d` or a quote stream.

### `GET /v1/symbols`

```json
{"symbols": [
  {"code": "RELIANCE", "name": "Reliance Industries", "tick": 0.05, "tradingview": "NSE:RELIANCE"},
  {"code": "GOLD", "name": "Gold futures", "tick": 1, "session_open": "09:00", "session_close": "23:30"}
]}
```

Only `code` is required. It cannot hold a comma or a line break, and with the short name it has to fit in 62 characters. `tick` is the smallest price step. `tradingview` is the name TradingView has for the symbol; the search finds it by that too, and news is looked up by it. `timezone`, `session_open`, `session_close` and `currency` override what `/v1/info` says.

With `"search": true`, answer `?q=` with the symbols it matches. OpenBar also asks for a code on its own, to learn about a symbol already in the watchlist, so an exact code must find its symbol.

### `GET /v1/bars`

```json
{"bars": [[1798861500000, 1287.5, 1290, 1286.1, 1289.4, 152300]]}
```

A bar is `[open time, open, high, low, close, volume]`; the volume may be left out.

- `end` is missing when the newest bars are wanted.
- `limit` is at most 5000, and is a wish: a page can be any size. OpenBar keeps asking for what is before the oldest bar it got until you answer `{"bars": []}`.
- Include the bar being formed.

### Streams

A connection is one subscription, and closing it is how OpenBar unsubscribes: there is nothing to keep track of. Use a WebSocket library, which answers pings by itself; OpenBar drops a connection that does not.

`/v1/stream/bars` sends the bar each time it changes, and once more with `closed` when it is done:

```json
{"bar": [1798861500000, 1287.5, 1290, 1286.1, 1289.4, 152300], "closed": false}
```

`/v1/stream/quotes` carries at most 200 symbols a connection. `prev_close` is what the day's change counts from, and may be left out:

```json
{"symbol": "RELIANCE", "price": 1289.4, "prev_close": 1280.0}
```

### Errors

Answer with an HTTP status and a sentence for the user, which the chart shows as it is. A stream can send the same object.

```json
{"error": "Your Kite login has expired. Please log in again."}
```

| Status | Meaning |
|---|---|
| 401 | The key is wrong |
| 404 | There is no such symbol |
| 429 | Too many requests. With `Retry-After` up to 30 seconds, OpenBar waits and asks again. |

## Addresses and keys

- If the user enters a key, every request carries `Authorization: Bearer <key>`. It is never in the URL. Check it in any bridge others can reach.
- `http://` works for this computer, the local network and Tailscale. A public address must be `https://`; put the bridge behind a reverse proxy such as Caddy, or use Tailscale.
- OpenBar does not follow redirects. It connects directly, without a proxy, to local and private addresses.
- The address and the key stay on the computer they were typed on. They are not synced, exported or shared. On another computer the chart says the source is not set up, with a button to add it.

## What OpenBar refuses

An answer over 16 MB, or a WebSocket message over 1 MB. A bar is dropped when its time is before 1973, in the future, or not later than the bar before it, and when its high or low does not hold its open and close. When half a page or more is like that, the chart says why instead. Bars from a bridge are never cached on disk.

## Not in the protocol yet

Orders, market depth, single trades and option chains.
