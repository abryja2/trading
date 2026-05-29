import json
import asyncio
import threading
from fastapi import FastAPI, WebSocket
import websocket
from collections import defaultdict
from datetime import datetime
import pytz

API_KEY = "uIHr0yJWrGOl2FbQBl2uib65Fh1b9fN7"

app = FastAPI()

clients = set()
candles = defaultdict(lambda: {
    "o": None, "h": -1e9, "l": 1e9, "c": None, "v": 0
})

eastern = pytz.timezone("US/Eastern")

SYMBOLS = ["AAPL", "TSLA", "NVDA", "AMD", "META", "SPY", "QQQ"]


def is_marubozu(o, h, l, c):
    rng = h - l
    if rng == 0:
        return False

    body = abs(c - o) / rng
    return body >= 0.8


def broadcast(msg):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    for ws in clients:
        try:
            loop.run_until_complete(ws.send_text(json.dumps(msg)))
        except:
            pass


def process_trade(symbol, price, volume, ts):
    minute = ts.replace(second=0, microsecond=0)

    c = candles[symbol]

    if c["o"] is None:
        c["o"] = price
        c["h"] = price
        c["l"] = price

    c["h"] = max(c["h"], price)
    c["l"] = min(c["l"], price)
    c["c"] = price
    c["v"] += volume

    if is_marubozu(c["o"], c["h"], c["l"], c["c"]):
        broadcast({
            "symbol": symbol,
            "signal": "MARUBOZU",
            "price": price
        })


def run_ws():
    def on_message(ws, message):
        data = json.loads(message)

        if data.get("ev") == "T":
            symbol = data["sym"]
            price = data["p"]
            volume = data["s"]
            ts = datetime.fromtimestamp(data["t"] / 1000, tz=eastern)

            if symbol in SYMBOLS:
                process_trade(symbol, price, volume, ts)

    def on_open(ws):
        ws.send(json.dumps({"action": "auth", "params": API_KEY}))
        ws.send(json.dumps({
            "action": "subscribe",
            "params": "T." + ",".join(SYMBOLS)
        }))

    ws = websocket.WebSocketApp(
        "wss://socket.polygon.io/stocks",
        on_message=on_message,
        on_open=on_open
    )

    ws.run_forever()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.add(websocket)

    try:
        while True:
            await websocket.receive_text()
    except:
        clients.remove(websocket)


@app.on_event("startup")
def startup():
    thread = threading.Thread(target=run_ws)
    thread.start()
