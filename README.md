# AlphaBot — Alpaca Crypto Trader (Combined)

Automated crypto trading platform combining:
- **AlphaBot** — multi-user Flask backend with auth, bot engine, and backtesting
- **Alpaca Crypto Trader** — real-time dashboard, AI decision engine (Claude), and Alpaca WebSocket stream

Runs on Railway. Connects to Alpaca Markets and Anthropic's Claude API.

---

## Architecture

```
Browser (Socket.IO + REST)
        │
        ▼
Flask + Flask-SocketIO  (app.py)
        │
        ├── JWT auth + SQLite/Postgres (User, Trade models)
        ├── TradingEngine  (bot/)          ← rule-based strategy + risk mgr
        ├── AI Brain       (ai_brain.py)   ← Claude-powered decision engine
        ├── Alpaca REST    (requests)       ← orders, account, bars
        └── Alpaca WS      (websocket-client, per-user thread)
                │
                └──► wss://stream.data.alpaca.markets  (live ticks/bars)
```

- **API keys live only on the server** — never sent to the browser
- Each authenticated user gets their own isolated market state, bot engine, and stream thread
- Socket.IO rooms (`user_{id}`) push live events: `stream_data`, `ai_decision`, `trade_executed`, `bot_event`

---

## Deploy to Railway

### 1. Push to GitHub
```bash
git init
git add .
git commit -m "init"
gh repo create alphabot --public --push
```

### 2. Create Railway project
1. Go to [railway.app](https://railway.app) → **New Project** → **Deploy from GitHub repo**
2. Select your repo — Railway uses `nixpacks.toml` to build with Python 3.11

### 3. Set environment variables
In Railway → **Variables** tab:

| Variable | Value |
|---|---|
| `ANTHROPIC_API_KEY` | Your Claude API key |
| `SECRET_KEY` | Random secret for Flask sessions |
| `JWT_SECRET_KEY` | Random secret for JWT tokens |
| `DATABASE_URL` | Postgres URL (or leave blank for SQLite) |

Alpaca keys are stored per-user in the database after connecting via the UI.

> Railway sets `PORT` automatically — do not add it.

---

## API Reference

### Auth
| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/auth/register` | Register new user |
| `POST` | `/api/auth/login` | Login, returns JWT |
| `GET`  | `/api/auth/me` | Current user info |

### Alpaca
| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/alpaca/connect` | Save Alpaca keys + validate |
| `GET`  | `/api/alpaca/account` | Account equity/cash |
| `GET`  | `/api/alpaca/positions` | All open positions |
| `GET`  | `/api/alpaca/positions/<symbol>` | Single position (syncs market state) |
| `GET`  | `/api/alpaca/orders` | Recent orders |
| `POST` | `/api/orders` | Place a market order |
| `DELETE`| `/api/orders` | Cancel all open orders |
| `GET`  | `/api/bars` | Historical OHLCV bars (seeds AI market state) |
| `GET`  | `/api/market/ohlcv` | OHLCV via bot engine |

### AI (Claude)
| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/ai/analyze` | One-shot Claude analysis |
| `GET`  | `/api/ai/last` | Last AI decision |
| `POST` | `/api/ai/start` | Start autonomous AI trading loop |
| `POST` | `/api/ai/stop` | Stop autonomous loop |

`/api/ai/start` body:
```json
{ "intervalSecs": 60, "cfg": { "tradeSize": 100, "minVotes": 2 } }
```

### Bot Engine (rule-based)
| Method | Endpoint | Description |
|---|---|---|
| `GET/POST` | `/api/bot/config` | Get or save strategy/risk config |
| `POST` | `/api/bot/start` | Start rule-based bot |
| `POST` | `/api/bot/stop` | Stop rule-based bot |
| `GET`  | `/api/bot/status` | Bot status + metrics |

### Stream
| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/stream/start` | Start Alpaca WS stream for a pair |
| `POST` | `/api/stream/stop` | Stop stream |

### Backtesting
| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/backtest/run` | Run historical backtest |

### Other
| Method | Endpoint | Description |
|---|---|---|
| `GET`  | `/api/trades` | Trade history (DB) |
| `GET`  | `/api/config` | Server-side key presence flags |
| `GET`  | `/health` | Health check |

---

## Socket.IO Events

### Client → Server
| Event | Payload | Description |
|---|---|---|
| `join` | `{ user_id }` | Join your user room |
| `subscribe_stream` | `{ token, pair }` | Start Alpaca stream |
| `unsubscribe_stream` | `{ token }` | Stop stream |

### Server → Client (in `user_{id}` room)
| Event | Description |
|---|---|
| `stream_data` | Raw Alpaca tick/bar messages |
| `ai_decision` | Claude decision: action, confidence, rationale |
| `trade_executed` | Confirmation of an AI-placed order |
| `bot_event` | Rule-based bot signals/fills |
| `stream_error` / `stream_closed` | Stream lifecycle |

---

## AI Decision Engine

Claude analyzes 14 indicators on each cycle and returns:

```json
{
  "action": "BUY | SELL | HOLD",
  "confidence": 0-100,
  "sizingMultiplier": 0.25 | 0.5 | 0.75 | 1.0 | 1.5 | 2.0,
  "rationale": "...",
  "keySignals": ["...", "...", "..."],
  "riskNote": "...",
  "stopLossDistance": null
}
```

Orders execute automatically when `confidence >= 65` in autonomous mode.

**Built-in risk rules (enforced in the prompt):**
- No buy when RSI > 75
- No sell without a position
- HOLD if session P&L down > 5%
- Reduce sizing during ATR volatility spikes

---

## Rule-Based Strategy (Bot Engine)

Three indicators vote; **2/3 majority** triggers a trade:

| Indicator | Buy signal | Sell signal |
|---|---|---|
| EMA crossover | Fast > Slow | Fast < Slow |
| RSI 14 | RSI < 30 (oversold) | RSI > 70 (overbought) |
| Bollinger %B | Below lower band | Above upper band |

---

## Local Development

```bash
cp .env.example .env
# Fill in ANTHROPIC_API_KEY, SECRET_KEY, JWT_SECRET_KEY
pip install -r requirements.txt
python app.py
# open http://localhost:5000
```
