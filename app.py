"""
AlphaBot Trading Platform — Combined Flask Backend
Merges the Python AlphaBot platform with the Node.js Alpaca Crypto Trader:
  • User auth, DB, bot engine, backtesting  (original Python)
  • AI decision engine, per-user market state, Alpaca WS relay  (from Node.js)
"""
import os
import json
import logging
import threading
import time
import requests
import websocket
from datetime import datetime, timedelta

from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
from flask_jwt_extended import (
    JWTManager, create_access_token,
    jwt_required, get_jwt_identity,
)
from flask_socketio import SocketIO, emit, join_room

from models.models import db, bcrypt, User, Trade
from bot import (
    TradingEngine, StrategyConfig, RiskConfig,
    get_account_info, get_open_positions, get_recent_orders,
    fetch_ohlcv, BacktestConfig, run_backtest, close_position,
)
from bot.data_feed import fetch_historical_for_backtest
from ai_brain import get_ai_decision, build_market_context

# ─── App setup ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

app = Flask(__name__, static_folder="static", static_url_path="")
app.config.update(
    SECRET_KEY=os.environ.get("SECRET_KEY", "change-me-in-prod-please"),
    JWT_SECRET_KEY=os.environ.get("JWT_SECRET_KEY", "jwt-change-me-too"),
    JWT_ACCESS_TOKEN_EXPIRES=timedelta(hours=24),
    SQLALCHEMY_DATABASE_URI=os.environ.get("DATABASE_URL", "sqlite:///alphabot.db"),
    SQLALCHEMY_TRACK_MODIFICATIONS=False,
)

db.init_app(app)
bcrypt.init_app(app)
jwt = JWTManager(app)
CORS(app, resources={r"/api/*": {"origins": "*"}})
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="eventlet")

MAX_BARS = 300
ALPACA_STREAM_URL = "wss://stream.data.alpaca.markets/v1beta3/crypto/us"


# ─── JWT error handlers ───────────────────────────────────────────────────────
@jwt.invalid_token_loader
def invalid_token_callback(reason):
    return jsonify({"error": f"Invalid token: {reason}"}), 401

@jwt.expired_token_loader
def expired_token_callback(header, payload):
    return jsonify({"error": "Token expired, please log in again"}), 401

@jwt.unauthorized_loader
def missing_token_callback(reason):
    return jsonify({"error": "Authorization required"}), 401


# ─── Per-user engine registry ─────────────────────────────────────────────────
_engines: dict[int, TradingEngine] = {}


def _get_or_build_engine(user: User) -> TradingEngine | None:
    if not user.alpaca_api_key:
        return None
    cfg_dict = {}
    if user.bot_config:
        try:
            cfg_dict = json.loads(user.bot_config)
        except Exception:
            pass

    strategy_cfg = StrategyConfig(
        ema_fast=cfg_dict.get("ema_fast", 9),
        ema_slow=cfg_dict.get("ema_slow", 21),
        ema_trend=cfg_dict.get("ema_trend", 200),
        rsi_period=cfg_dict.get("rsi_period", 14),
        rsi_overbought=cfg_dict.get("rsi_overbought", 70),
        rsi_oversold=cfg_dict.get("rsi_oversold", 30),
        atr_sl_multiplier=cfg_dict.get("atr_sl_mult", 2.0),
        atr_tp_multiplier=cfg_dict.get("atr_tp_mult", 4.0),
        bb_period=cfg_dict.get("bb_period", 20),
        bb_std=cfg_dict.get("bb_std", 2.0),
        trailing_stop=cfg_dict.get("trailing_stop", True),
    )
    risk_cfg = RiskConfig(
        risk_per_trade_pct=cfg_dict.get("risk_pct", 1.0),
        daily_max_loss_pct=cfg_dict.get("daily_loss_pct", 5.0),
        max_open_trades=cfg_dict.get("max_trades", 3),
    )

    def on_event(payload):
        socketio.emit("bot_event", payload, room=f"user_{user.id}")

    return TradingEngine(
        user_id=user.id,
        api_key=user.alpaca_api_key,
        secret_key=user.alpaca_secret_key,
        symbols=cfg_dict.get("symbols", ["BTC/USD", "ETH/USD"]),
        timeframe=cfg_dict.get("timeframe", "15m"),
        paper=user.alpaca_paper,
        strategy_cfg=strategy_cfg,
        risk_cfg=risk_cfg,
        on_event=on_event,
        log_dir="logs",
        asset_class=cfg_dict.get("asset_class", "crypto"),
        poll_interval=cfg_dict.get("poll_interval", 60),
    )


# ─── Per-user market state (for AI quick-analysis mode) ──────────────────────
_market_states: dict[int, dict] = {}


def _get_market_state(user_id: int) -> dict:
    if user_id not in _market_states:
        _market_states[user_id] = {
            "prices": [], "highs": [], "lows": [], "volumes": [],
            "pair": "BTC/USD",
            "position": None,
            "cash": 0.0, "equity": 0.0,
            "sessionStartEquity": 0.0, "sessionPnl": 0.0,
            "recentTrades": [],
            "lastAIDecision": None,
            "aiMode": False,
            "aiTimer": None,
            "cfg": {"tradeSize": 100, "minVotes": 2},
        }
    return _market_states[user_id]


def _push_tick(state: dict, price: float, volume: float = 0.0):
    state["prices"].append(price)
    state["highs"].append(price)
    state["lows"].append(price)
    state["volumes"].append(volume)
    for key in ("prices", "highs", "lows", "volumes"):
        if len(state[key]) > MAX_BARS:
            state[key].pop(0)


# ─── Alpaca WS relay (per-user background threads) ───────────────────────────
_alpaca_ws: dict[int, websocket.WebSocketApp] = {}
_alpaca_ws_threads: dict[int, threading.Thread] = {}


def _start_alpaca_stream(user_id: int, api_key: str, secret_key: str, pair: str):
    """Spin up a background thread that connects to Alpaca's crypto stream
    and relays messages to the user's Socket.IO room."""
    _stop_alpaca_stream(user_id)

    def on_open(ws):
        ws.send(json.dumps({"action": "auth", "key": api_key, "secret": secret_key}))
        logger.info(f"[WS:{user_id}] Authenticating…")

    def on_message(ws, message):
        msgs = json.loads(message)
        state = _get_market_state(user_id)
        for m in msgs:
            if m.get("T") == "success" and m.get("msg") == "authenticated":
                logger.info(f"[WS:{user_id}] Authenticated — subscribing to {pair}")
                ws.send(json.dumps({"action": "subscribe", "trades": [pair], "bars": [pair]}))

            elif m.get("T") == "t" and m.get("S") == pair:
                _push_tick(state, float(m["p"]), float(m.get("s", 0)))

            elif m.get("T") == "b" and m.get("S") == pair:
                last = len(state["prices"]) - 1
                if last >= 0:
                    state["highs"][last] = max(state["highs"][last], float(m["h"]))
                    state["lows"][last]  = min(state["lows"][last],  float(m["l"]))

        socketio.emit("stream_data", msgs, room=f"user_{user_id}")

    def on_error(ws, error):
        logger.error(f"[WS:{user_id}] Error: {error}")
        socketio.emit("stream_error", {"msg": str(error)}, room=f"user_{user_id}")

    def on_close(ws, code, msg):
        logger.info(f"[WS:{user_id}] Closed ({code})")
        socketio.emit("stream_closed", {}, room=f"user_{user_id}")

    ws = websocket.WebSocketApp(
        ALPACA_STREAM_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    _alpaca_ws[user_id] = ws

    thread = threading.Thread(target=ws.run_forever, daemon=True)
    _alpaca_ws_threads[user_id] = thread
    thread.start()
    logger.info(f"[WS:{user_id}] Stream thread started for {pair}")


def _stop_alpaca_stream(user_id: int):
    ws = _alpaca_ws.pop(user_id, None)
    if ws:
        try:
            ws.close()
        except Exception:
            pass


# ─── Alpaca REST helpers ──────────────────────────────────────────────────────
def _alpaca_base(paper: bool) -> str:
    return "https://paper-api.alpaca.markets" if paper else "https://api.alpaca.markets"


def _alpaca_headers(api_key: str, secret_key: str) -> dict:
    return {
        "APCA-API-KEY-ID":    api_key,
        "APCA-API-SECRET-KEY": secret_key,
        "Content-Type":       "application/json",
    }


# ─── Auth helpers ─────────────────────────────────────────────────────────────
def current_user() -> User | None:
    uid = get_jwt_identity()
    try:
        return User.query.get(int(uid)) if uid else None
    except (ValueError, TypeError):
        return None


# ─── Auth routes ──────────────────────────────────────────────────────────────
@app.route("/api/auth/register", methods=["POST"])
def register():
    data     = request.get_json() or {}
    email    = data.get("email", "").strip().lower()
    username = data.get("username", "").strip()
    password = data.get("password", "")
    if not email or not username or not password:
        return jsonify({"error": "All fields required"}), 400
    if len(password) < 8:
        return jsonify({"error": "Password must be at least 8 characters"}), 400
    if User.query.filter_by(email=email).first():
        return jsonify({"error": "Email already registered"}), 409
    if User.query.filter_by(username=username).first():
        return jsonify({"error": "Username taken"}), 409
    user = User(email=email, username=username)
    user.set_password(password)
    db.session.add(user)
    db.session.commit()
    token = create_access_token(identity=str(user.id))
    return jsonify({"token": token, "user": user.to_dict()}), 201


@app.route("/api/auth/login", methods=["POST"])
def login():
    data     = request.get_json() or {}
    email    = data.get("email", "").strip().lower()
    password = data.get("password", "")
    user = User.query.filter_by(email=email).first()
    if not user or not user.check_password(password):
        return jsonify({"error": "Invalid credentials"}), 401
    token = create_access_token(identity=str(user.id))
    return jsonify({"token": token, "user": user.to_dict()}), 200


@app.route("/api/auth/me", methods=["GET"])
@jwt_required()
def me():
    user = current_user()
    if not user:
        return jsonify({"error": "User not found"}), 404
    return jsonify(user.to_dict())


# ─── Alpaca credentials ───────────────────────────────────────────────────────
@app.route("/api/alpaca/connect", methods=["POST"])
@jwt_required()
def connect_alpaca():
    user = current_user()
    data       = request.get_json() or {}
    api_key    = data.get("api_key", "").strip()
    secret_key = data.get("secret_key", "").strip()
    paper      = data.get("paper", True)
    if not api_key or not secret_key:
        return jsonify({"error": "API key and secret required"}), 400
    try:
        account = get_account_info(api_key, secret_key, paper)
        if not account:
            return jsonify({"error": "Could not authenticate with Alpaca"}), 401
    except Exception as e:
        return jsonify({"error": f"Alpaca auth failed: {str(e)}"}), 401
    user.alpaca_api_key    = api_key
    user.alpaca_secret_key = secret_key
    user.alpaca_paper      = paper
    db.session.commit()
    return jsonify({"message": "Alpaca connected", "account": account})


@app.route("/api/alpaca/account", methods=["GET"])
@jwt_required()
def alpaca_account():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    account = get_account_info(user.alpaca_api_key, user.alpaca_secret_key, user.alpaca_paper)
    # Sync equity/cash into market state
    state = _get_market_state(user.id)
    state["equity"] = float(account.get("equity", 0))
    state["cash"]   = float(account.get("cash", 0))
    if not state["sessionStartEquity"]:
        state["sessionStartEquity"] = state["equity"]
    state["sessionPnl"] = state["equity"] - state["sessionStartEquity"]
    return jsonify(account)


@app.route("/api/alpaca/positions", methods=["GET"])
@jwt_required()
def alpaca_positions():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    positions = get_open_positions(user.alpaca_api_key, user.alpaca_secret_key, user.alpaca_paper)
    return jsonify(positions)


@app.route("/api/alpaca/orders", methods=["GET"])
@jwt_required()
def alpaca_orders():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    orders = get_recent_orders(user.alpaca_api_key, user.alpaca_secret_key, user.alpaca_paper)
    return jsonify(orders)


# ─── Orders (direct placement) ───────────────────────────────────────────────
@app.route("/api/orders", methods=["POST"])
@jwt_required()
def place_order():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    body = request.get_json() or {}
    r = requests.post(
        f"{_alpaca_base(user.alpaca_paper)}/v2/orders",
        headers=_alpaca_headers(user.alpaca_api_key, user.alpaca_secret_key),
        json=body,
    )
    data = r.json()
    if r.ok:
        state = _get_market_state(user.id)
        last_price = state["prices"][-1] if state["prices"] else 0
        state["recentTrades"].append({
            "side": body.get("side"), "price": last_price,
            "status": "filled", "ts": datetime.utcnow().isoformat(),
        })
        if len(state["recentTrades"]) > 20:
            state["recentTrades"].pop(0)
    return jsonify(data), r.status_code


@app.route("/api/orders", methods=["DELETE"])
@jwt_required()
def cancel_orders():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    r = requests.delete(
        f"{_alpaca_base(user.alpaca_paper)}/v2/orders",
        headers=_alpaca_headers(user.alpaca_api_key, user.alpaca_secret_key),
    )
    return jsonify({"ok": True}), r.status_code


# ─── Bars / market data ───────────────────────────────────────────────────────
@app.route("/api/bars", methods=["GET"])
@jwt_required()
def get_bars():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400

    symbol    = request.args.get("symbol", "BTC/USD")
    timeframe = request.args.get("timeframe", "1Min")
    limit     = request.args.get("limit", 200)
    start     = request.args.get("start")
    end       = request.args.get("end")

    url = (
        f"https://data.alpaca.markets/v1beta3/crypto/us/bars"
        f"?symbols={requests.utils.quote(symbol)}&timeframe={timeframe}&limit={limit}"
    )
    if start: url += f"&start={start}"
    if end:   url += f"&end={end}"

    r = requests.get(url, headers=_alpaca_headers(user.alpaca_api_key, user.alpaca_secret_key))
    data = r.json()
    bars = data.get("bars", {}).get(symbol, [])

    if bars:
        state = _get_market_state(user.id)
        state["prices"]  = [b["c"] for b in bars]
        state["highs"]   = [b["h"] for b in bars]
        state["lows"]    = [b["l"] for b in bars]
        state["volumes"] = [b["v"] for b in bars]
        state["pair"]    = symbol

    return jsonify(data), r.status_code


@app.route("/api/market/ohlcv", methods=["GET"])
@jwt_required()
def market_ohlcv():
    user      = current_user()
    symbol    = request.args.get("symbol", "BTC/USD")
    timeframe = request.args.get("timeframe", "15m")
    limit     = int(request.args.get("limit", 100))
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    df = fetch_ohlcv(symbol, timeframe, user.alpaca_api_key, user.alpaca_secret_key, limit=limit)
    if df.empty:
        return jsonify({"error": "No data"}), 404
    return jsonify({
        "symbol": symbol, "timeframe": timeframe,
        "data": [
            {"t": str(idx), "o": round(row["open"], 4), "h": round(row["high"], 4),
             "l": round(row["low"], 4),  "c": round(row["close"], 4), "v": round(row["volume"], 2)}
            for idx, row in df.iterrows()
        ],
    })


# ─── Bot config & control ─────────────────────────────────────────────────────
@app.route("/api/bot/config", methods=["GET", "POST"])
@jwt_required()
def bot_config():
    user = current_user()
    if request.method == "GET":
        cfg = {}
        if user.bot_config:
            try:
                cfg = json.loads(user.bot_config)
            except Exception:
                pass
        return jsonify(cfg)
    data = request.get_json() or {}
    user.bot_config = json.dumps(data)
    db.session.commit()
    return jsonify({"message": "Config saved"})


@app.route("/api/bot/start", methods=["POST"])
@jwt_required()
def bot_start():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Connect Alpaca first"}), 400
    if user.id in _engines and _engines[user.id].is_running:
        return jsonify({"message": "Bot already running"})
    engine = _get_or_build_engine(user)
    if not engine:
        return jsonify({"error": "Could not build engine"}), 500
    _engines[user.id] = engine
    engine.start()
    return jsonify({"message": "Bot started", "paper": user.alpaca_paper})


@app.route("/api/bot/stop", methods=["POST"])
@jwt_required()
def bot_stop():
    user = current_user()
    if user.id in _engines:
        _engines[user.id].stop()
        del _engines[user.id]
    return jsonify({"message": "Bot stopped"})


@app.route("/api/bot/status", methods=["GET"])
@jwt_required()
def bot_status():
    user = current_user()
    if user.id not in _engines:
        return jsonify({"running": False})
    return jsonify(_engines[user.id].get_status())


# ─── AI — one-shot analysis ───────────────────────────────────────────────────
@app.route("/api/ai/analyze", methods=["POST"])
@jwt_required()
def ai_analyze():
    user = current_user()
    claude_key = os.environ.get("ANTHROPIC_API_KEY") or request.headers.get("x-claude-key", "")
    if not claude_key:
        return jsonify({"error": "ANTHROPIC_API_KEY not set"}), 401

    state = _get_market_state(user.id)
    if len(state["prices"]) < 30:
        return jsonify({"error": "Insufficient price data (need 30+ bars). Load bars or wait for stream ticks."}), 400

    body = request.get_json() or {}
    if body.get("cfg"):
        state["cfg"].update(body["cfg"])

    try:
        decision = get_ai_decision(state, claude_key)
    except Exception as e:
        logger.error(f"[AI:{user.id}] analyze error: {e}")
        return jsonify({"error": str(e)}), 500

    state["lastAIDecision"] = {**decision, "timestamp": datetime.utcnow().isoformat()}
    socketio.emit("ai_decision", state["lastAIDecision"], room=f"user_{user.id}")
    return jsonify(state["lastAIDecision"])


# ─── AI — get last decision ────────────────────────────────────────────────────
@app.route("/api/ai/last", methods=["GET"])
@jwt_required()
def ai_last():
    user  = current_user()
    state = _get_market_state(user.id)
    return jsonify(
        state["lastAIDecision"]
        or {"action": "HOLD", "confidence": 0, "rationale": "No analysis run yet.", "keySignals": [], "riskNote": ""}
    )


# ─── AI — start autonomous loop ───────────────────────────────────────────────
@app.route("/api/ai/start", methods=["POST"])
@jwt_required()
def ai_start():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Connect Alpaca first"}), 400

    claude_key = os.environ.get("ANTHROPIC_API_KEY") or request.headers.get("x-claude-key", "")
    if not claude_key:
        return jsonify({"error": "ANTHROPIC_API_KEY not set"}), 401

    body         = request.get_json() or {}
    interval_sec = max(30, body.get("intervalSecs", 60))
    state        = _get_market_state(user.id)

    if body.get("cfg"):
        state["cfg"].update(body["cfg"])

    # Stop any existing loop
    state["aiMode"] = False
    time.sleep(0.1)

    state["aiMode"] = True

    def ai_loop():
        logger.info(f"[AI:{user.id}] Auto-loop started — every {interval_sec}s")
        while state["aiMode"]:
            if len(state["prices"]) >= 30:
                try:
                    logger.info(f"[AI:{user.id}] Analyzing {state['pair']}…")
                    decision = get_ai_decision(state, claude_key)
                    state["lastAIDecision"] = {**decision, "timestamp": datetime.utcnow().isoformat()}
                    logger.info(f"[AI:{user.id}] {decision['action']} | {decision['confidence']}% | {decision['rationale']}")
                    socketio.emit("ai_decision", state["lastAIDecision"], room=f"user_{user.id}")

                    can_buy  = decision["action"] == "BUY"  and decision["confidence"] >= 65 and not state["position"]
                    can_sell = decision["action"] == "SELL" and decision["confidence"] >= 65 and state["position"]

                    if can_buy or can_sell:
                        notional = round(state["cfg"]["tradeSize"] * (decision.get("sizingMultiplier") or 1.0), 2)
                        sym      = state["pair"].replace("/", "")
                        side     = decision["action"].lower()
                        r = requests.post(
                            f"{_alpaca_base(user.alpaca_paper)}/v2/orders",
                            headers=_alpaca_headers(user.alpaca_api_key, user.alpaca_secret_key),
                            json={"symbol": sym, "notional": str(notional),
                                  "side": side, "type": "market", "time_in_force": "gtc"},
                        )
                        order = r.json()
                        if r.ok:
                            logger.info(f"[AI:{user.id}] ✓ {side.upper()} ${notional} {sym}")
                            state["recentTrades"].append({
                                "side": side,
                                "price": state["prices"][-1],
                                "status": "ai-filled",
                                "ts": datetime.utcnow().isoformat(),
                                "confidence": decision["confidence"],
                            })
                            if len(state["recentTrades"]) > 20:
                                state["recentTrades"].pop(0)
                            socketio.emit("trade_executed", {
                                "side": side, "notional": notional, "symbol": sym,
                                "confidence": decision["confidence"],
                            }, room=f"user_{user.id}")
                        else:
                            logger.error(f"[AI:{user.id}] ✗ Order failed: {order.get('message')}")

                except Exception as e:
                    logger.error(f"[AI:{user.id}] Loop error: {e}")

            time.sleep(interval_sec)

        logger.info(f"[AI:{user.id}] Auto-loop stopped")

    t = threading.Thread(target=ai_loop, daemon=True)
    t.start()
    return jsonify({"ok": True, "intervalSecs": interval_sec})


# ─── AI — stop autonomous loop ────────────────────────────────────────────────
@app.route("/api/ai/stop", methods=["POST"])
@jwt_required()
def ai_stop():
    user  = current_user()
    state = _get_market_state(user.id)
    state["aiMode"] = False
    return jsonify({"ok": True})


# ─── Alpaca stream — subscribe / unsubscribe ──────────────────────────────────
@app.route("/api/stream/start", methods=["POST"])
@jwt_required()
def stream_start():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    body = request.get_json() or {}
    pair = body.get("pair", "BTC/USD")
    _get_market_state(user.id)["pair"] = pair
    _start_alpaca_stream(user.id, user.alpaca_api_key, user.alpaca_secret_key, pair)
    return jsonify({"ok": True, "pair": pair})


@app.route("/api/stream/stop", methods=["POST"])
@jwt_required()
def stream_stop():
    user = current_user()
    _stop_alpaca_stream(user.id)
    return jsonify({"ok": True})


# ─── Position sync helper ─────────────────────────────────────────────────────
@app.route("/api/alpaca/positions/<symbol>", methods=["GET"])
@jwt_required()
def alpaca_position_symbol(symbol):
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    r = requests.get(
        f"{_alpaca_base(user.alpaca_paper)}/v2/positions/{symbol}",
        headers=_alpaca_headers(user.alpaca_api_key, user.alpaca_secret_key),
    )
    data = r.json()
    state = _get_market_state(user.id)
    if r.ok:
        state["position"] = {
            "qty":          float(data["qty"]),
            "avgEntry":     float(data["avg_entry_price"]),
            "unrealizedPnl": float(data["unrealized_pl"]),
        }
    else:
        state["position"] = None
    return jsonify(data), r.status_code


# ─── Backtesting ──────────────────────────────────────────────────────────────
@app.route("/api/backtest/run", methods=["POST"])
@jwt_required()
def backtest_run():
    user = current_user()
    if not user.alpaca_api_key:
        return jsonify({"error": "Alpaca not connected"}), 400
    data      = request.get_json() or {}
    symbol    = data.get("symbol", "BTC/USD")
    timeframe = data.get("timeframe", "15m")
    start_str = data.get("start", "2024-01-01")
    end_str   = data.get("end",   "2024-12-31")
    capital   = float(data.get("capital", 10000))
    asset_cls = data.get("asset_class", "crypto")
    from datetime import datetime as dt
    try:
        start = dt.fromisoformat(start_str)
        end   = dt.fromisoformat(end_str)
    except ValueError:
        return jsonify({"error": "Invalid date format (use YYYY-MM-DD)"}), 400
    df = fetch_historical_for_backtest(
        symbol, timeframe,
        user.alpaca_api_key, user.alpaca_secret_key,
        start, end, asset_cls,
    )
    if df.empty or len(df) < 250:
        return jsonify({"error": "Not enough historical data (need 250+ bars)"}), 400
    strategy_cfg = StrategyConfig(**{
        k: v for k, v in data.get("strategy", {}).items() if hasattr(StrategyConfig, k)
    })
    risk_cfg = RiskConfig(**{
        k: v for k, v in data.get("risk", {}).items() if hasattr(RiskConfig, k)
    })
    cfg    = BacktestConfig(initial_capital=capital, strategy=strategy_cfg, risk=risk_cfg)
    result = run_backtest(df, cfg)
    return jsonify(result.to_dict())


# ─── Trade history ────────────────────────────────────────────────────────────
@app.route("/api/trades", methods=["GET"])
@jwt_required()
def get_trades():
    user   = current_user()
    trades = Trade.query.filter_by(user_id=user.id).order_by(Trade.created_at.desc()).limit(100).all()
    return jsonify([t.to_dict() for t in trades])


# ─── Server config (Claude / Alpaca key presence) ────────────────────────────
@app.route("/api/config", methods=["GET"])
def server_config():
    return jsonify({
        "claudeKeySet": bool(os.environ.get("ANTHROPIC_API_KEY")),
        "env":          os.environ.get("ALPACA_ENV", "paper"),
    })


# ─── Socket.IO events ─────────────────────────────────────────────────────────
@socketio.on("join")
def ws_join(data):
    uid = data.get("user_id")
    if uid:
        join_room(f"user_{uid}")
        emit("joined", {"room": f"user_{uid}"})


@socketio.on("subscribe_stream")
def ws_subscribe_stream(data):
    """Client asks to start (or switch) the Alpaca stream."""
    from flask_jwt_extended import decode_token
    token = data.get("token", "")
    pair  = data.get("pair", "BTC/USD")
    try:
        payload = decode_token(token)
        uid = int(payload["sub"])
        user = User.query.get(uid)
        if user and user.alpaca_api_key:
            _get_market_state(uid)["pair"] = pair
            _start_alpaca_stream(uid, user.alpaca_api_key, user.alpaca_secret_key, pair)
            emit("stream_subscribed", {"pair": pair})
    except Exception as e:
        emit("stream_error", {"msg": str(e)})


@socketio.on("unsubscribe_stream")
def ws_unsubscribe_stream(data):
    from flask_jwt_extended import decode_token
    token = data.get("token", "")
    try:
        payload = decode_token(token)
        uid = int(payload["sub"])
        _stop_alpaca_stream(uid)
        emit("stream_stopped", {})
    except Exception as e:
        emit("stream_error", {"msg": str(e)})


# ─── Serve React SPA ──────────────────────────────────────────────────────────
@app.route("/", defaults={"path": ""})
@app.route("/<path:path>")
def serve_spa(path):
    if path and os.path.exists(os.path.join(app.static_folder, path)):
        return send_from_directory(app.static_folder, path)
    return send_from_directory(app.static_folder, "index.html")


# ─── Health check ─────────────────────────────────────────────────────────────
@app.route("/health")
def health():
    return jsonify({"status": "ok", "ts": datetime.utcnow().isoformat()})


# ─── Bootstrap ────────────────────────────────────────────────────────────────
with app.app_context():
    db.create_all()
    logger.info("Database tables initialised.")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    socketio.run(app, host="0.0.0.0", port=port, debug=False)
