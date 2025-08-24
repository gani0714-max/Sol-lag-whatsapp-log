SOL Lag WhatsApp Bot — server.py



Deploy as a Web Service on Render (free tier). The Flask app exposes /health and /status

so Render keeps it alive, while a background thread runs the Bybit WebSocket bot.



Env vars required on Render:

TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_WHATSAPP_FROM, WHATSAPP_TO

BIN_SECONDS (default 5), WINDOW_MIN (default 120), MAX_LAG_MIN (30), MIN_CORR (0.6),

MIN_LAG_SEC (120), COOLDOWN_SEC (600)

import os import time import json import threading import asyncio from math import ceil

import numpy as np from flask import Flask, jsonify from twilio.rest import Client import websockets

---------- Config from env ----------

TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "") TWILIO_AUTH_TOKEN  = os.getenv("TWILIO_AUTH_TOKEN", "") TWILIO_WHATSAPP_FROM = os.getenv("TWILIO_WHATSAPP_FROM", "whatsapp:+14155238886") WHATSAPP_TO          = os.getenv("WHATSAPP_TO", "")

BIN_SECONDS = int(os.getenv("BIN_SECONDS", 5)) WINDOW_MIN  = int(os.getenv("WINDOW_MIN", 120)) MAX_LAG_MIN = int(os.getenv("MAX_LAG_MIN", 30)) MIN_CORR    = float(os.getenv("MIN_CORR", 0.6)) MIN_LAG_SEC = int(os.getenv("MIN_LAG_SEC", 120)) COOLDOWN_SEC = int(os.getenv("COOLDOWN_SEC", 600))

BYBIT_WS = "wss://stream.bybit.com/v5/public/spot" BYBIT_ARGS = ["publicTrade.BTCUSDT", "publicTrade.ETHUSDT", "publicTrade.SOLUSDT"]

---------- Helpers ----------

def log_returns(price_series): arr = np.array(price_series, dtype=float) arr = arr[~np.isnan(arr)] if len(arr) < 2: return np.array([]) return np.diff(np.log(arr))

def pearson_corr(x, y): n = min(len(x), len(y)) if n < 2: return 0.0 xx = np.array(x[-n:], dtype=float) yy = np.array(y[-n:], dtype=float) if xx.std() == 0 or yy.std() == 0: return 0.0 return float(np.corrcoef(xx, yy)[0, 1])

def lag_at_max_corr(a, b, max_lag_bins): a = np.asarray(a, dtype=float) b = np.asarray(b, dtype=float) n = min(len(a), len(b)) if n < 50: return 0, 0.0 a = a[-n:] b = b[-n:] best_lag, best_r = 0, 0.0 for lag in range(-max_lag_bins, max_lag_bins + 1): if lag == 0: aa, bb = a, b elif lag > 0: aa, bb = a[:-lag], b[lag:] else: aa, bb = a[-lag:], b[:lag] if len(aa) < 10: continue r = pearson_corr(aa, bb) if abs(r) > abs(best_r): best_r, best_lag = r, lag return best_lag, float(best_r)

---------- Twilio ----------

def send_whatsapp(message): if not (TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and WHATSAPP_TO): print("Twilio creds/recipient missing. Skipping send:", message) return client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN) client.messages.create(body=message, from_=TWILIO_WHATSAPP_FROM, to=WHATSAPP_TO) print("✅ WhatsApp alert sent")

---------- Flask app ----------

app = Flask(name) latest_metrics = { "updated": None, "same_corr": {}, "lags": {}, "last_alert": None, "bin_seconds": BIN_SECONDS, "window_min": WINDOW_MIN, }

@app.route("/health") def health(): return {"ok": True}

@app.route("/status") def status(): return jsonify(latest_metrics)

---------- Bot core (async) ----------

async def bybit_public_trades(): sub_msg = {"op": "subscribe", "args": BYBIT_ARGS} while True: try: async with websockets.connect(BYBIT_WS, ping_interval=20, ping_timeout=20, close_timeout=10) as ws: await ws.send(json.dumps(sub_msg)) while True: raw = await ws.recv() msg = json.loads(raw) if "topic" not in msg or "data" not in msg: continue topic = msg["topic"] data = msg["data"] or [] for trade in data: p = float(trade.get("p")) t = int(trade.get("T")) sym = topic.split(".")[1] yield sym, t, p except Exception as e: print("WS reconnect (Bybit):", e) await asyncio.sleep(1)

async def run_bot_loop(): symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"] series  = {k: [] for k in symbols} buffers = {k: [] for k in symbols} bins_t  = []

last_bin_end = None
last_alert_ts = 0.0

async def consumer():
    async for sym, t, p in bybit_public_trades():
        buffers[sym].append((t, p))

consumer_task = asyncio.create_task(consumer())

try:
    print("📡 Bot connected. Streaming trades…")
    while True:
        now = int(time.time() * 1000)
        if last_bin_end is None:
            last_bin_end = now - (now % (BIN_SECONDS * 1000))
        bin_end = last_bin_end + BIN_SECONDS * 1000

        if now >= bin_end:
            for sym in symbols:
                bucket = buffers[sym]
                idx = next((i for i, (tt, _) in enumerate(bucket) if tt >= bin_end), -1)
                in_bin = bucket if idx == -1 else bucket[:idx]
                rest   = [] if idx == -1 else bucket[idx:]
                if in_bin:
                    last_price = in_bin[-1][1]
                else:
                    last_price = series[sym][-1] if series[sym] else np.nan
                series[sym].append(last_price)
                buffers[sym] = rest

            bins_t.append(bin_end)
            last_bin_end = bin_end

            max_bins = ceil((WINDOW_MIN * 60) / BIN_SECONDS)
            for sym in symbols:
                series[sym] = series[sym][-max_bins:]
            bins_t[:] = bins_t[-max_bins:]

            # metrics
            def lr(sym):
                return log_returns(series[sym])
            r_btc, r_eth, r_sol = lr("BTCUSDT"), lr("ETHUSDT"), lr("SOLUSDT")
            same = {
                "BTC_ETH": float(pearson_corr(r_btc, r_eth)),
                "BTC_SOL": float(pearson_corr(r_btc, r_sol)),
                "ETH_SOL": float(pearson_corr(r_eth, r_sol)),
            }
            max_lag_bins = int((MAX_LAG_MIN * 60) // BIN_SECONDS)
            lag_be, r_be = lag_at_max_corr(r_btc, r_eth, max_lag_bins)
            lag_bs, r_bs = lag_at_max_corr(r_btc, r_sol, max_lag_bins)
            lag_es, r_es = lag_at_max_corr(r_eth, r_sol, max_lag_bins)
            lags = {
                "BTC_ETH": {"lag_bins": int(lag_be), "r": float(r_be), "seconds": int(lag_be * BIN_SECONDS)},
                "BTC_SOL": {"lag_bins": int(lag_bs), "r": float(r_bs), "seconds": int(lag_bs * BIN_SECONDS)},
                "ETH_SOL": {"lag_bins": int(lag_es), "r": float(r_es), "seconds": int(lag_es * BIN_SECONDS)},
            }

            latest_metrics.update({
                "updated": int(time.time()),
                "same_corr": same,
                "lags": lags,
                "last_alert": int(last_alert_ts) if last_alert_ts else None,
            })

            # alerts
            def should_alert(corr, seconds):
                return (abs(corr) >= MIN_CORR) and (abs(seconds) >= MIN_LAG_SEC)

            alerts = []
            if should_alert(r_bs, lags["BTC_SOL"]["seconds"]):
                dir_txt = "SOL lags BTC" if lags["BTC_SOL"]["lag_bins"] > 0 else "BTC lags SOL"
                alerts.append(("BTC↔SOL", dir_txt, r_bs, lags["BTC_SOL"]["seconds"]))
            if should_alert(r_es, lags["ETH_SOL"]["seconds"]):
                dir_txt = "SOL lags ETH" if lags["ETH_SOL"]["lag_bins"] > 0 else "ETH lags SOL"
                alerts.append(("ETH↔SOL", dir_txt, r_es, lags["ETH_SOL"]["seconds"]))

            now_s = time.time()
            if alerts and (now_s - last_alert_ts >= COOLDOWN_SEC):
                parts = [f"• {pair}: {direction} by ~{abs(sec)}s (r={corr:.2f})" for (pair, direction, corr, sec) in alerts]
                msg = (
                    "⚠️ SOL Lag Alert\n" + "\n".join(parts) +
                    f"\nBin={BIN_SECONDS}s | Window={WINDOW_MIN}m | Corr≥{MIN_CORR} | Lag≥{MIN_LAG_SEC}s"
                )
                try:
                    send_whatsapp(msg)
                    last_alert_ts = now_s
                    latest_metrics["last_alert"] = int(last_alert_ts)
                except Exception as e:
                    print("WhatsApp send failed:", e)

        await asyncio.sleep(0.25)
finally:
    consumer_task.cancel()

---------- Launch bot in background thread when Flask starts ----------

_bot_started = False

def _start_bot_once(): global _bot_started if _bot_started: return _bot_started = True def runner(): loop = asyncio.new_event_loop() asyncio.set_event_loop(loop) loop.run_until_complete(run_bot_loop()) t = threading.Thread(target=runner, daemon=True) t.start()

@app.before_request def ensure_bot(): # Starting bot on first request (or you can call it at module import) _start_bot_once()

Optionally start immediately on import (uncomment if preferred)

_start_bot_once()

if name == "main": # Local run: python server.py _start_bot_once() app.run(host="0.0.0.0", port=int(os.getenv("PORT", 5000)))

