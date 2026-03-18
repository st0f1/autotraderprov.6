"""
ai_brain.py — Claude-powered trading decision engine
Python port of ai-brain.js; returns a decision dict with action/confidence/rationale/sizing.
"""
import json
import anthropic

MODEL = "claude-sonnet-4-20250514"
MAX_BARS = 300


# ─── INDICATOR MATH ───────────────────────────────────────────────────────────

def ema(data: list[float], period: int) -> float | None:
    if len(data) < period:
        return None
    k = 2 / (period + 1)
    e = sum(data[:period]) / period
    for i in range(period, len(data)):
        e = data[i] * k + e * (1 - k)
    return e


def rsi(data: list[float], period: int = 14) -> float | None:
    if len(data) < period + 1:
        return None
    sl = data[-(period + 1):]
    g = l = 0.0
    for i in range(1, len(sl)):
        d = sl[i] - sl[i - 1]
        if d > 0:
            g += d
        else:
            l -= d
    ag, al = g / period, l / period
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


def boll(data: list[float], period: int = 20) -> dict | None:
    if len(data) < period:
        return None
    s = data[-period:]
    m = sum(s) / period
    sd = (sum((x - m) ** 2 for x in s) / period) ** 0.5
    return {"upper": m + 2 * sd, "lower": m - 2 * sd, "mid": m}


def macd(data: list[float], fast: int = 12, slow: int = 26, signal: int = 9) -> dict | None:
    if len(data) < slow + signal:
        return None
    ema_fast = ema(data, fast)
    ema_slow = ema(data, slow)
    if ema_fast is None or ema_slow is None:
        return None
    macd_line = ema_fast - ema_slow
    history = []
    for i in range(slow, len(data) + 1):
        ef = ema(data[:i], fast)
        es = ema(data[:i], slow)
        if ef is not None and es is not None:
            history.append(ef - es)
    signal_line = ema(history, signal) if len(history) >= signal else None
    return {
        "macdLine": macd_line,
        "signalLine": signal_line,
        "histogram": (macd_line - signal_line) if signal_line is not None else None,
    }


def atr(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> float | None:
    if len(closes) < period + 1:
        return None
    trs = []
    for i in range(1, len(closes)):
        h, lo, pc = highs[i], lows[i], closes[i - 1]
        trs.append(max(h - lo, abs(h - pc), abs(lo - pc)))
    return sum(trs[-period:]) / period


def vwap(prices: list[float], volumes: list[float]) -> float | None:
    if not prices or not volumes:
        return None
    pv = sum(p * v for p, v in zip(prices, volumes))
    v_total = sum(volumes)
    return pv / v_total if v_total else None


def percent_change(prices: list[float], bars: int) -> float | None:
    if len(prices) < bars + 1:
        return None
    old = prices[-(bars + 1)]
    cur = prices[-1]
    return ((cur - old) / old) * 100


# ─── BUILD MARKET CONTEXT ────────────────────────────────────────────────────

def build_market_context(state: dict) -> dict:
    prices  = state["prices"]
    highs   = state["highs"]
    lows    = state["lows"]
    volumes = state["volumes"]
    p = prices[-1]

    bb = boll(prices, 20)
    m  = macd(prices)

    ind = {
        "price":     p,
        "ema12":     ema(prices, 12),
        "ema26":     ema(prices, 26),
        "ema50":     ema(prices, 50),
        "ema200":    ema(prices, 200),
        "rsi14":     rsi(prices, 14),
        "rsi7":      rsi(prices, 7),
        "bb":        bb,
        "macd":      m,
        "atr14":     atr(highs, lows, prices, 14),
        "vwap":      vwap(prices, volumes),
        "change1m":  percent_change(prices, 1),
        "change5m":  percent_change(prices, 5),
        "change15m": percent_change(prices, 15),
        "change1h":  percent_change(prices, 60),
    }

    bb_pct = None
    if bb and (bb["upper"] - bb["lower"]) != 0:
        bb_pct = ((p - bb["lower"]) / (bb["upper"] - bb["lower"])) * 100

    return {
        "indicators":   ind,
        "bbPct":        bb_pct,
        "position":     state.get("position"),
        "cash":         state.get("cash", 0),
        "equity":       state.get("equity", 0),
        "sessionPnl":   state.get("sessionPnl", 0),
        "recentTrades": state.get("recentTrades", []),
        "pair":         state.get("pair", "BTC/USD"),
        "cfg":          state.get("cfg", {}),
        "priceHistory": prices[-20:],
    }


# ─── ASK CLAUDE ──────────────────────────────────────────────────────────────

def get_ai_decision(state: dict, api_key: str) -> dict:
    ctx      = build_market_context(state)
    ind      = ctx["indicators"]
    bb_pct   = ctx["bbPct"]
    position = ctx["position"]
    pair     = ctx["pair"]
    cfg      = ctx["cfg"]

    def f(v, d=4):
        return f"{v:.{d}f}" if v is not None else "N/A"

    ema_signal = (
        "BULLISH (fast above slow)" if ind["ema12"] and ind["ema26"] and ind["ema12"] > ind["ema26"]
        else "BEARISH (fast below slow)" if ind["ema12"] and ind["ema26"]
        else "no signal"
    )
    vwap_signal = (
        "ABOVE" if ind["vwap"] and ind["price"] > ind["vwap"]
        else "BELOW" if ind["vwap"]
        else "N/A"
    )
    pos_str = (
        f"LONG {position['qty']} units @ avg ${position['avgEntry']:.4f} "
        f"(unrealized P&L: {'+' if position['unrealizedPnl'] >= 0 else ''}${position['unrealizedPnl']:.2f})"
        if position else "NONE"
    )
    spnl = ctx["sessionPnl"]
    trades = ctx["recentTrades"]
    trade_lines = (
        "\n".join(f"{t['side'].upper()} @ ${t['price']:.4f} — {t['status']}" for t in trades[-5:])
        if trades else "No recent trades"
    )

    macd_data = ind["macd"] or {}

    system_prompt = f"""You are an expert quantitative crypto trading analyst making real-time decisions for an automated trading bot on Alpaca Markets.

Your role is to analyze technical indicators and market conditions for {pair} and return a precise JSON trading decision.

DECISION FRAMEWORK:
- Weigh ALL indicators holistically — don't rely on any single signal
- Consider market momentum, mean reversion potential, and risk/reward
- Account for current position — avoid overtrading or fighting a winning position
- Be conservative with sizing when uncertainty is high
- Protect capital first; profits second

RISK RULES (mandatory):
- Never recommend buying when RSI > 75 (overbought extreme)
- Never recommend selling short if no position exists
- If session P&L is down more than 5%, recommend HOLD until clear reversal signal
- Reduce size recommendation when ATR is unusually high (volatility spike)

You must respond with ONLY valid JSON — no markdown, no explanation outside the JSON."""

    user_prompt = f"""Analyze this market data for {pair} and return a trading decision.

## Current Price
${f(ind['price'])}

## Moving Averages
- EMA 12: {f(ind['ema12']) if ind['ema12'] else 'insufficient data'}
- EMA 26: {f(ind['ema26']) if ind['ema26'] else 'insufficient data'}
- EMA 50: {f(ind['ema50']) if ind['ema50'] else 'insufficient data'}
- EMA 200: {f(ind['ema200']) if ind['ema200'] else 'insufficient data'}
- EMA 12/26 signal: {ema_signal}

## Momentum
- RSI 7: {f(ind['rsi7'], 1)}
- RSI 14: {f(ind['rsi14'], 1)}
- MACD line: {f(macd_data.get('macdLine'), 6)}
- MACD signal: {f(macd_data.get('signalLine'), 6)}
- MACD histogram: {f(macd_data.get('histogram'), 6)}

## Volatility & Structure
- Bollinger Upper: {f(ind['bb']['upper']) if ind['bb'] else 'N/A'}
- Bollinger Mid: {f(ind['bb']['mid']) if ind['bb'] else 'N/A'}
- Bollinger Lower: {f(ind['bb']['lower']) if ind['bb'] else 'N/A'}
- Bollinger %B: {f(bb_pct, 1) if bb_pct is not None else 'N/A'}% (0=lower band, 100=upper band)
- ATR 14: {f(ind['atr14'])}
- VWAP: {f(ind['vwap'])}
- Price vs VWAP: {vwap_signal}

## Price Changes
- 1 bar:  {f(ind['change1m'],  3)}%
- 5 bars: {f(ind['change5m'],  3)}%
- 15 bars:{f(ind['change15m'], 3)}%
- 60 bars:{f(ind['change1h'],  3)}%

## Recent Price History (last 20 bars, newest last)
{', '.join(f(p) for p in ctx['priceHistory'])}

## Account State
- Equity: ${ctx['equity']:.2f}
- Available cash: ${ctx['cash']:.2f}
- Session P&L: {'+' if spnl >= 0 else ''}${spnl:.2f}
- Current position: {pos_str}

## Recent Trades (last 5)
{trade_lines}

## Strategy Config
- Trade size: ${cfg.get('tradeSize', 100)}
- Min indicator votes for rule-based: {cfg.get('minVotes', 2)}/3

Respond with ONLY this JSON (no markdown, no extra text):
{{
  "action": "BUY" | "SELL" | "HOLD",
  "confidence": 0-100,
  "sizingMultiplier": 0.25 | 0.5 | 0.75 | 1.0 | 1.5 | 2.0,
  "rationale": "2-3 sentence explanation of the key factors driving this decision",
  "keySignals": ["signal 1", "signal 2", "signal 3"],
  "riskNote": "one sentence on the main risk to this trade or why holding",
  "stopLossDistance": null | number (% below entry to suggest stop)
}}"""

    client = anthropic.Anthropic(api_key=api_key)
    message = client.messages.create(
        model=MODEL,
        max_tokens=500,
        system=system_prompt,
        messages=[{"role": "user", "content": user_prompt}],
    )

    text  = message.content[0].text
    clean = text.replace("```json", "").replace("```", "").strip()
    decision = json.loads(clean)

    if decision.get("action") not in ("BUY", "SELL", "HOLD"):
        raise ValueError(f"Invalid action from Claude: {decision.get('action')}")

    return decision
