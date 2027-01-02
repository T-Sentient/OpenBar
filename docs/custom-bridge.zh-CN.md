# 自定义数据源：桥接协议

[English](custom-bridge.md)

OpenBar 可以显示它本来不认识的行情：你券商的 API、你付费的数据商、你自己的数据库。你写一个小程序（**桥接**），回答下面这几个 HTTP 请求，OpenBar 去连它。不用改 OpenBar 的代码，桥接用什么语言写都行，放在同一台电脑或别的机器上都行。

最少只要 3 个 GET 接口，推送是可选的。协议只读行情，不能下单。

## 先跑起来

把下面的代码存成 `bridge.py`，运行 `python3 bridge.py`。它只用 Python 标准库，接的是 [Bitstamp](https://www.bitstamp.net) 的行情：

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

然后在 OpenBar 里：

1. 打开「设置 › 数据源 › 自定义数据源」，填一个短名，比如 `bitstamp`，点「添加」。
2. 地址保持 `http://127.0.0.1:8770`，点「测试连接」。它会把协议走一遍，哪里不对直接告诉你。
3. 点「确认」，打开品种搜索，在「交易所」里选这个数据源。

品种写作 `@bitstamp:btcusd`：前面是你起的短名，后面是桥接自己的代码。图表、画线、警报和自选都用它认品种，所以短名加好后不能改，显示名可以改。

## 接口

时间一律是 Unix **毫秒**（UTC），K 线的时间是**开盘**时刻。返回 JSON。

| 接口 | 必须 | 返回 |
|---|---|---|
| `GET /v1/info` | 是 | 桥接是什么、支持什么 |
| `GET /v1/symbols` | 是 | 全部品种；声明了 `"search": true` 就返回 `?q=` 搜到的 |
| `GET /v1/bars?symbol&interval&end&limit` | 是 | 开盘时刻不晚于 `end` 的 K 线，从旧到新 |
| `WS /v1/stream/bars?symbol&interval` | 否 | 正在走的那根 K 线 |
| `WS /v1/stream/quotes?symbols=A,B` | 否 | 自选列表的报价 |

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

| 字段 | 含义 |
|---|---|
| `protocol` | 写 `1`，必填。 |
| `name` | 数据源的名字，用户没填显示名时用它。 |
| `intervals` | 你有哪些周期，必填。单位是 `s`、`m`、`h`、`d`、`w`、`M`：`1m`、`1h`（不是 `60m`）、`1d`、`1w`、`1M`。 |
| `streams` | 提供哪些 WebSocket：`bars`、`quotes`。没有就不写。 |
| `search` | 品种太多、列不完时写 `true`。超过两万个左右建议用它。 |
| `poll` | 没有推送时每隔几秒问一次。不写是 5，最小 1。 |
| `delay` | 行情晚多少**分钟**，会显示在图上。 |
| `timezone`、`session_open`、`session_close` | 交易时段。开盘和收盘要一起写，收盘不晚于开盘表示第二天收盘。都不写就当作 24 小时交易，按 UTC 零点分日。 |
| `currency` | 显示在数据源名字旁边。 |

你没列的周期由 OpenBar 拼：30 分钟、4 小时用分钟或小时拼，日线用小时或分钟拼，周线、月线用日线拼，都从开盘时刻算起。**有 `1d` 就尽量列上**：用分钟拼日线要请求很多次；自选里的当日涨跌也要有 `1d` 或报价推送才显示。

### `GET /v1/symbols`

```json
{"symbols": [
  {"code": "RELIANCE", "name": "Reliance Industries", "tick": 0.05, "tradingview": "NSE:RELIANCE"},
  {"code": "GOLD", "name": "Gold futures", "tick": 1, "session_open": "09:00", "session_close": "23:30"}
]}
```

只有 `code` 必填，里面不能有逗号和换行，和短名加起来不超过 62 个字符。`tick` 是最小变动价位。`tradingview` 是这个品种在 TradingView 上的写法，搜索时输入它也能找到，新闻也按它查。`timezone`、`session_open`、`session_close`、`currency` 可以覆盖 `/v1/info` 里的默认值。

声明了 `"search": true` 时，按 `?q=` 返回匹配的品种。OpenBar 也会直接拿代码来问，用来认出已经在自选里的品种，所以输入完整代码必须能搜到它。

### `GET /v1/bars`

```json
{"bars": [[1798861500000, 1287.5, 1290, 1286.1, 1289.4, 152300]]}
```

一根 K 线是 `[开盘时刻, 开, 高, 低, 收, 量]`，量可以不写。

- 要最新的 K 线时不带 `end`。
- `limit` 最大 5000，只是期望值，每页给多少都行。OpenBar 会一直往前要，直到你返回 `{"bars": []}`。
- 正在走的那根也要给。

### 推送

一条连接就是一个订阅，OpenBar 关掉连接就是退订，你不用维护订阅表。请用现成的 WebSocket 库，它会自动回应 ping；不回应的连接会被断开。

`/v1/stream/bars` 在 K 线每次变化时发一条，收盘时再带上 `closed` 发一条：

```json
{"bar": [1798861500000, 1287.5, 1290, 1286.1, 1289.4, 152300], "closed": false}
```

`/v1/stream/quotes` 每条连接最多 200 个品种。`prev_close` 是当日涨跌的起算价，可以不写：

```json
{"symbol": "RELIANCE", "price": 1289.4, "prev_close": 1280.0}
```

### 出错

返回 HTTP 状态码和一句给用户看的话，图上会原样显示。推送里也可以发同样的对象。

```json
{"error": "Kite 的登录已过期，请重新登录"}
```

| 状态码 | 含义 |
|---|---|
| 401 | 密钥不对 |
| 404 | 没有这个品种 |
| 429 | 请求太频繁。带 30 秒以内的 `Retry-After` 时，OpenBar 会等一会儿再问 |

## 地址和密钥

- 用户填了密钥时，每个请求都带 `Authorization: Bearer <密钥>`，不会写进网址。别人能访问到的桥接一定要校验它。
- 本机、局域网和 Tailscale 可以用 `http://`，公网地址必须是 `https://`：在桥接前面放一个 Caddy 之类的反向代理，或者走 Tailscale。
- OpenBar 不跟随跳转。本机和私有网段的地址直接连，不走代理。
- 地址和密钥只留在填写它的那台电脑上，不同步、不导出、不进分享链接。换一台电脑，图上会提示没有配置这个数据源，旁边有去添加的按钮。

## OpenBar 不收什么

超过 16 MB 的返回、超过 1 MB 的 WebSocket 消息。时间在 1973 年以前、在将来、或不晚于前一根的 K 线会被丢掉，最高最低价包不住开盘收盘价的也会。一页里有一半或更多不合格时，图上会直接说明原因。桥接的 K 线不会缓存到磁盘。

## 协议里还没有的

下单、盘口深度、逐笔成交和期权链。
