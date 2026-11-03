#!/usr/bin/env python3
"""
Generates the Generative UI Candlestick Price Chart Dashboard:
NIFTY Spot vs Gamma Walls, Rejection Zones, TWAP & Breakout Bands
Features:
- Japanese Candlestick chart
- Interactive Timeframe Switcher: 1m / 3m / 5m / 15m
- Dynamic Overlays: TWAP, Upper Band (+1.5σ), Lower Band (-1.5σ), Call Wall (CW), CW-20 Zone, Put Wall (PW), PW+20 Zone
- Live Trade Execution Beacons
- Tooltip & Crosshair Inspection
- PCR & Regime Imbalance Sub-Chart
"""

import json
from datetime import datetime
import clickhouse_connect

def fetch_and_generate():
    client = clickhouse_connect.get_client(
        host="uwmxpy364g.ap-south-1.aws.clickhouse.cloud",
        port=8443,
        username="default",
        password="WqJbsqU5_Odq4",
        secure=True
    )

    timeframes = {
        "1m": "1 MINUTE",
        "3m": "3 MINUTE",
        "5m": "5 MINUTE",
        "15m": "15 MINUTE"
    }

    candle_datasets = {}

    for tf_key, tf_interval in timeframes.items():
        sql = f"""
        WITH raw_agg AS (
            SELECT 
                toStartOfInterval(timestamp, INTERVAL {tf_interval}) AS time,
                argMin(spot_price, timestamp) AS o,
                max(spot_price) AS h,
                min(spot_price) AS l,
                argMax(spot_price, timestamp) AS c,
                argMax(spot_twap, timestamp) AS tw,
                argMax(upper_band, timestamp) AS u_band,
                argMax(lower_band, timestamp) AS l_band,
                argMax(call_wall, timestamp) AS c_wall,
                argMax(put_wall, timestamp) AS p_wall,
                argMax(pcr, timestamp) AS pcr_val,
                argMax(total_pnl, timestamp) AS pnl_val,
                argMax(total_lots, timestamp) AS lots_val,
                argMax(entry_premium, timestamp) AS entry_prem_val
            FROM default.strategy_tick_pnl
            WHERE (model_id = 'OPTION_BUYING') AND (date = today())
            GROUP BY time
        )
        SELECT 
            time,
            round(o, 2) AS open,
            round(h, 2) AS high,
            round(l, 2) AS low,
            round(c, 2) AS close,
            round(tw, 2) AS twap,
            round(u_band, 2) AS ub,
            round(l_band, 2) AS lb,
            if(c_wall > 0, round(c_wall, 2), null) AS cw,
            if(c_wall > 0, round(c_wall - 20, 2), null) AS cw_zone,
            if(p_wall > 0, round(p_wall, 2), null) AS pw,
            if(p_wall > 0, round(p_wall + 20, 2), null) AS pw_zone,
            round(pcr_val, 3) AS pcr,
            round(abs(pcr_val - 1.0), 3) AS pcr_imb,
            round(pnl_val, 2) AS pnl,
            lots_val AS lots,
            round(entry_prem_val, 2) AS entry_prem
        FROM raw_agg
        ORDER BY time ASC
        """
        df = client.query_df(sql)
        candles = []
        for _, r in df.iterrows():
            candles.append({
                "time": r["time"].strftime("%H:%M"),
                "full_time": r["time"].strftime("%H:%M:%S"),
                "open": float(r["open"]),
                "high": float(r["high"]),
                "low": float(r["low"]),
                "close": float(r["close"]),
                "twap": float(r["twap"]) if r["twap"] else 0.0,
                "ub": float(r["ub"]) if r["ub"] else 0.0,
                "lb": float(r["lb"]) if r["lb"] else 0.0,
                "cw": float(r["cw"]) if r["cw"] else 0.0,
                "cw_zone": float(r["cw_zone"]) if r["cw_zone"] else 0.0,
                "pw": float(r["pw"]) if r["pw"] else 0.0,
                "pw_zone": float(r["pw_zone"]) if r["pw_zone"] else 0.0,
                "pcr": float(r["pcr"]) if r["pcr"] else 1.0,
                "pcr_imb": float(r["pcr_imb"]) if r["pcr_imb"] else 0.0,
                "pnl": float(r["pnl"]) if r["pnl"] else 0.0,
                "lots": int(r["lots"]) if r["lots"] else 0,
                "entry_prem": float(r["entry_prem"]) if r["entry_prem"] else 0.0
            })
        candle_datasets[tf_key] = candles

    # Fetch trade annotations
    q_trades = """
    SELECT 
        timestamp,
        leg_type,
        strike,
        option_type,
        lots,
        entry_price,
        current_price,
        pnl,
        status,
        spot_entry_price,
        spot_sl_price
    FROM default.strategy_trades
    WHERE model_id = 'OPTION_BUYING' AND date = today()
    ORDER BY timestamp ASC
    """
    trades_df = client.query_df(q_trades)
    trade_events = []
    if not trades_df.empty:
        first_t = trades_df.iloc[0]
        trade_events.append({
            "time": first_t["timestamp"].strftime("%H:%M"),
            "full_time": first_t["timestamp"].strftime("%H:%M:%S"),
            "type": "ENTRY",
            "leg": str(first_t["leg_type"]),
            "strike": int(first_t["strike"]),
            "opt_type": str(first_t["option_type"]),
            "lots": int(first_t["lots"]),
            "entry_px": float(first_t["entry_price"]),
            "spot_px": float(first_t["spot_entry_price"]),
            "spot_sl": float(first_t["spot_sl_price"])
        })

    latest_5m = candle_datasets["5m"][-1] if candle_datasets["5m"] else {}

    html_code = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>NIFTY Candlestick Price Chart vs Gamma Walls & Bands</title>
  <script src="https://www.gstatic.com/antigravity/web/dev/tailwindcss.min.js"></script>
  <style>
    :root {{
      --bg: #090d16;
      --card-bg: #111827;
      --border: #1f2937;
      --green: #10b981;
      --red: #ef4444;
      --yellow: #fbbf24;
      --orange: #f97316;
      --cyan: #06b6d4;
      --purple: #a855f7;
      --coral: #f87171;
      --mint: #34d399;
    }}
    body {{
      background: var(--bg);
      color: #f3f4f6;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }}
    .tf-btn.active {{
      background: #2563eb;
      color: #ffffff;
      font-weight: 700;
      border-color: #3b82f6;
      box-shadow: 0 0 12px rgba(37, 99, 235, 0.4);
    }}
    .glow-candle {{
      filter: drop-shadow(0 0 2px rgba(0, 0, 0, 0.5));
    }}
    .beacon {{
      animation: pulse 2s infinite;
    }}
    @keyframes pulse {{
      0% {{ r: 6px; opacity: 1; }}
      50% {{ r: 12px; opacity: 0.3; }}
      100% {{ r: 6px; opacity: 1; }}
    }}
  </style>
</head>
<body class="p-6">
  <div class="max-w-7xl mx-auto space-y-5">

    <!-- Header & Controls Bar -->
    <div class="flex flex-col md:flex-row justify-between items-start md:items-center bg-[var(--card-bg)] border border-[var(--border)] rounded-2xl p-5 shadow-xl gap-4">
      <div>
        <div class="flex items-center gap-3">
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
            ● LIVE SESSION 2026-11-03
          </span>
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-blue-500/10 text-blue-400 border border-blue-500/20">
            JAPANESE CANDLESTICKS
          </span>
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-purple-500/10 text-purple-400 border border-purple-500/20">
            GEX & EXPANDING TWAP
          </span>
        </div>
        <h1 class="text-2xl font-bold mt-2 text-white">NIFTY Candlestick vs Gamma Walls & Breakout Bands</h1>
        <p class="text-xs text-gray-400 mt-1">Multi-timeframe candlestick chart (1m / 3m / 5m / 15m) with GEX boundaries and TWAP volatility envelopes</p>
      </div>

      <!-- Timeframe Buttons & Grafana Quicklink -->
      <div class="flex flex-wrap items-center gap-2">
        <span class="text-xs text-gray-400 uppercase font-semibold mr-1">Timeframe:</span>
        <div class="inline-flex p-1 bg-gray-800/80 rounded-xl border border-gray-700">
          <button onclick="switchTimeframe('1m')" id="btn-1m" class="tf-btn px-3 py-1.5 text-xs rounded-lg font-medium transition text-gray-300 hover:text-white">1m</button>
          <button onclick="switchTimeframe('3m')" id="btn-3m" class="tf-btn px-3 py-1.5 text-xs rounded-lg font-medium transition text-gray-300 hover:text-white">3m</button>
          <button onclick="switchTimeframe('5m')" id="btn-5m" class="tf-btn active px-3 py-1.5 text-xs rounded-lg font-medium transition text-gray-300 hover:text-white">5m</button>
          <button onclick="switchTimeframe('15m')" id="btn-15m" class="tf-btn px-3 py-1.5 text-xs rounded-lg font-medium transition text-gray-300 hover:text-white">15m</button>
        </div>
        <a href="http://localhost:3000/d/nifty-candlestick-gamma/74c2101" target="_blank" class="ml-2 px-3.5 py-2 text-xs font-semibold text-white bg-blue-600 hover:bg-blue-500 rounded-xl transition shadow-lg shadow-blue-600/30 flex items-center gap-1.5">
          Grafana Candlestick ↗
        </a>
      </div>
    </div>

    <!-- Live Metrics Grid -->
    <div class="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-3">
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">NIFTY Latest Spot</div>
        <div class="text-xl font-bold text-yellow-400 mt-0.5" id="kpi-spot">{latest_5m.get('close', 0.0):,.2f}</div>
        <div class="text-[11px] text-gray-400 mt-0.5">O: <span id="kpi-open" class="text-gray-200">{latest_5m.get('open', 0.0):,.1f}</span> | H: <span id="kpi-high" class="text-emerald-400">{latest_5m.get('high', 0.0):,.1f}</span></div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">Expanding TWAP</div>
        <div class="text-xl font-bold text-orange-400 mt-0.5" id="kpi-twap">{latest_5m.get('twap', 0.0):,.2f}</div>
        <div class="text-[11px] text-gray-400 mt-0.5">L: <span id="kpi-low" class="text-rose-400">{latest_5m.get('low', 0.0):,.1f}</span></div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">Call Wall (Resistance)</div>
        <div class="text-xl font-bold text-red-400 mt-0.5" id="kpi-cw">{latest_5m.get('cw', 0.0):,.0f}</div>
        <div class="text-[11px] text-rose-300 mt-0.5">Zone: {latest_5m.get('cw_zone', 0.0):,.0f} (CW-20)</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">Put Wall (Support)</div>
        <div class="text-xl font-bold text-emerald-400 mt-0.5" id="kpi-pw">{latest_5m.get('pw', 0.0):,.0f}</div>
        <div class="text-[11px] text-teal-300 mt-0.5">Zone: {latest_5m.get('pw_zone', 0.0):,.0f} (PW+20)</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">Gamma Wall Spread</div>
        <div class="text-xl font-bold text-purple-300 mt-0.5" id="kpi-spread">{(latest_5m.get('cw', 0.0) - latest_5m.get('pw', 0.0)):,.0f} pts</div>
        <div class="text-[11px] text-gray-400 mt-0.5">MR Min Gate: ≥ 150 pts</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-xl p-3.5">
        <div class="text-[11px] text-gray-400 uppercase font-medium">Active Position</div>
        <div class="text-base font-bold text-yellow-300 mt-0.5">23500 CE</div>
        <div class="text-[11px] text-amber-300 mt-0.5">17 Lots @ ₹137.85</div>
      </div>
    </div>

    <!-- Main Candlestick Chart Card -->
    <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-2xl p-5 shadow-xl">
      <div class="flex flex-col md:flex-row justify-between items-start md:items-center pb-3 border-b border-[var(--border)] gap-2">
        <div class="flex items-center gap-3">
          <h2 class="text-base font-semibold text-white" id="chart-title">NIFTY 5-Minute Candlestick Chart</h2>
          <span class="text-xs px-2.5 py-0.5 rounded-full bg-blue-500/20 text-blue-300 font-mono" id="candle-count-badge">10 Candles</span>
        </div>

        <!-- Overlays Legend & Toggles -->
        <div class="flex flex-wrap items-center gap-3 text-xs">
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input type="checkbox" id="toggle-twap" checked onchange="redrawChart()" class="rounded bg-gray-700 border-gray-600 text-orange-500 focus:ring-0">
            <span class="flex items-center gap-1 text-orange-400"><span class="w-2.5 h-0.5 bg-orange-500"></span> TWAP</span>
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input type="checkbox" id="toggle-bands" checked onchange="redrawChart()" class="rounded bg-gray-700 border-gray-600 text-cyan-500 focus:ring-0">
            <span class="flex items-center gap-1 text-cyan-400"><span class="w-2.5 h-0.5 bg-cyan-400"></span> ±1.5σ Bands</span>
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input type="checkbox" id="toggle-cw" checked onchange="redrawChart()" class="rounded bg-gray-700 border-gray-600 text-red-500 focus:ring-0">
            <span class="flex items-center gap-1 text-red-400"><span class="w-2.5 h-0.5 bg-red-500"></span> Call Wall (23600)</span>
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input type="checkbox" id="toggle-pw" checked onchange="redrawChart()" class="rounded bg-gray-700 border-gray-600 text-emerald-500 focus:ring-0">
            <span class="flex items-center gap-1 text-emerald-400"><span class="w-2.5 h-0.5 bg-emerald-500"></span> Put Wall (23500)</span>
          </label>
        </div>
      </div>

      <!-- Candlestick SVG Container -->
      <div class="relative w-full h-[500px] mt-3" id="chart-box">
        <svg id="candlestick-svg" class="w-full h-full cursor-crosshair overflow-visible"></svg>
        
        <!-- Hover Candlestick Tooltip -->
        <div id="candle-tooltip" class="absolute hidden pointer-events-none bg-gray-900/95 backdrop-blur-md border border-gray-700 text-xs p-3.5 rounded-xl shadow-2xl z-30 space-y-1.5 min-w-[210px]"></div>
      </div>
    </div>

    <!-- Sub-Chart: PCR & Regime Dynamics -->
    <div class="bg-[var(--card-bg)] border border-[var(--border)] rounded-2xl p-5 shadow-xl">
      <div class="flex justify-between items-center mb-2">
        <h3 class="text-sm font-semibold text-white">PCR Imbalance Regime Curve</h3>
        <div class="text-xs text-gray-400 flex items-center gap-4">
          <span class="flex items-center gap-1"><span class="w-2 h-0.5 bg-cyan-400"></span> Breakout Gate (≥ 0.20)</span>
          <span class="flex items-center gap-1"><span class="w-2 h-0.5 bg-amber-400"></span> Mean Reversion Max (&lt; 0.25)</span>
        </div>
      </div>
      <div class="relative w-full h-[180px]" id="pcr-box">
        <svg id="pcr-sub-svg" class="w-full h-full overflow-visible"></svg>
      </div>
    </div>

  </div>

  <script>
    const DATASETS = {json.dumps(candle_datasets)};
    const TRADE_EVENTS = {json.dumps(trade_events)};
    let currentTF = '5m';

    function switchTimeframe(tf) {{
      currentTF = tf;
      document.querySelectorAll('.tf-btn').forEach(b => b.classList.remove('active'));
      document.getElementById('btn-' + tf).classList.add('active');
      document.getElementById('chart-title').innerText = `NIFTY ${{tf.toUpperCase()}} Candlestick Chart`;
      redrawChart();
    }}

    function redrawChart() {{
      const candles = DATASETS[currentTF] || [];
      document.getElementById('candle-count-badge').innerText = `${{candles.length}} Candles`;

      const svg = document.getElementById('candlestick-svg');
      const box = document.getElementById('chart-box');
      const W = box.clientWidth || 1100;
      const H = box.clientHeight || 500;
      svg.setAttribute('viewBox', `0 0 ${{W}} ${{H}}`);

      if (candles.length === 0) return;

      const pad = {{ top: 30, right: 70, bottom: 40, left: 60 }};
      const plotW = W - pad.left - pad.right;
      const plotH = H - pad.top - pad.bottom;

      // Price range
      let minP = Infinity, maxP = -Infinity;
      candles.forEach(c => {{
        [c.low, c.high, c.twap, c.ub, c.lb, c.cw, c.pw].forEach(p => {{
          if (p > 1000) {{
            if (p < minP) minP = p;
            if (p > maxP) maxP = p;
          }}
        }});
      }});
      minP -= 15;
      maxP += 15;

      const getX = (idx) => pad.left + (idx / Math.max(1, candles.length - 1)) * plotW;
      const getY = (val) => pad.top + plotH - ((val - minP) / (maxP - minP)) * plotH;

      let html = '';

      // Grid Lines & Price Ticks
      const step = 20;
      const startP = Math.ceil(minP / step) * step;
      for (let p = startP; p <= maxP; p += step) {{
        const y = getY(p);
        html += `<line x1="${{pad.left}}" y1="${{y}}" x2="${{W - pad.right}}" y2="${{y}}" stroke="#1f2937" stroke-width="1" stroke-dasharray="3 3" />`;
        html += `<text x="${{W - pad.right + 8}}" y="${{y + 4}}" fill="#6b7280" font-size="11" font-family="monospace">${{p}}</text>`;
      }}

      const showTwap = document.getElementById('toggle-twap').checked;
      const showBands = document.getElementById('toggle-bands').checked;
      const showCw = document.getElementById('toggle-cw').checked;
      const showPw = document.getElementById('toggle-pw').checked;

      // 1. Breakout Bands Envelope Area
      if (showBands) {{
        let area = '';
        candles.forEach((c, i) => {{
          if (c.ub > 1000) area += (area === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.ub)}}`;
        }});
        for (let i = candles.length - 1; i >= 0; i--) {{
          if (candles[i].lb > 1000) area += ` L ${{getX(i)}} ${{getY(candles[i].lb)}}`;
        }}
        area += ' Z';
        html += `<path d="${{area}}" fill="rgba(6, 182, 212, 0.05)" />`;
        
        // Band lines
        let ubPath = '', lbPath = '';
        candles.forEach((c, i) => {{
          if (c.ub > 1000) ubPath += (ubPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.ub)}}`;
          if (c.lb > 1000) lbPath += (lbPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.lb)}}`;
        }});
        html += `<path d="${{ubPath}}" stroke="var(--cyan)" stroke-width="1.5" fill="none" opacity="0.8" />`;
        html += `<path d="${{lbPath}}" stroke="var(--purple)" stroke-width="1.5" fill="none" opacity="0.8" />`;
      }}

      // 2. Gamma Wall Overlays
      if (showCw) {{
        let cwPath = '', cwzPath = '';
        candles.forEach((c, i) => {{
          if (c.cw > 1000) cwPath += (cwPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.cw)}}`;
          if (c.cw_zone > 1000) cwzPath += (cwzPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.cw_zone)}}`;
        }});
        html += `<path d="${{cwPath}}" stroke="var(--red)" stroke-width="2" fill="none" />`;
        html += `<path d="${{cwzPath}}" stroke="var(--coral)" stroke-width="1" stroke-dasharray="4 3" fill="none" />`;
      }}

      if (showPw) {{
        let pwPath = '', pwzPath = '';
        candles.forEach((c, i) => {{
          if (c.pw > 1000) pwPath += (pwPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.pw)}}`;
          if (c.pw_zone > 1000) pwzPath += (pwzPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.pw_zone)}}`;
        }});
        html += `<path d="${{pwPath}}" stroke="var(--green)" stroke-width="2" fill="none" />`;
        html += `<path d="${{pwzPath}}" stroke="var(--mint)" stroke-width="1" stroke-dasharray="4 3" fill="none" />`;
      }}

      // 3. Expanding TWAP Line
      if (showTwap) {{
        let twPath = '';
        candles.forEach((c, i) => {{
          if (c.twap > 1000) twPath += (twPath === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(c.twap)}}`;
        }});
        html += `<path d="${{twPath}}" stroke="var(--orange)" stroke-width="2" stroke-dasharray="6 4" fill="none" />`;
      }}

      // 4. Japanese Candlesticks
      const candleWidth = Math.max(4, Math.min(22, (plotW / candles.length) * 0.65));
      candles.forEach((c, i) => {{
        const cx = getX(i);
        const isUp = c.close >= c.open;
        const color = isUp ? 'var(--green)' : 'var(--red)';
        const yOpen = getY(c.open);
        const yClose = getY(c.close);
        const yHigh = getY(c.high);
        const yLow = getY(c.low);

        const bodyTop = Math.min(yOpen, yClose);
        const bodyH = Math.max(2, Math.abs(yClose - yOpen));

        // Upper & Lower Wicks
        html += `<line x1="${{cx}}" y1="${{yHigh}}" x2="${{cx}}" y2="${{yLow}}" stroke="${{color}}" stroke-width="1.5" />`;
        // Candle Body
        html += `<rect x="${{cx - candleWidth / 2}}" y="${{bodyTop}}" width="${{candleWidth}}" height="${{bodyH}}" rx="1" fill="${{color}}" stroke="${{color}}" class="glow-candle" />`;
      }});

      // 5. Trade Execution Beacons
      TRADE_EVENTS.forEach(evt => {{
        const idx = candles.findIndex(c => c.time >= evt.time);
        if (idx >= 0) {{
          const cx = getX(idx);
          const cy = getY(evt.spot_px);
          html += `
            <circle cx="${{cx}}" cy="${{cy}}" r="10" fill="none" stroke="#fbbf24" stroke-width="2" class="beacon" />
            <circle cx="${{cx}}" cy="${{cy}}" r="5" fill="#fbbf24" />
            <line x1="${{cx}}" y1="${{pad.top}}" x2="${{cx}}" y2="${{H - pad.bottom}}" stroke="#fbbf24" stroke-width="1.5" stroke-dasharray="3 3" />
            <g transform="translate(${{Math.min(W - 220, cx + 12)}}, ${{cy - 35}})">
              <rect x="0" y="0" width="180" height="42" rx="8" fill="#1e293b" stroke="#fbbf24" stroke-width="1.2" />
              <text x="8" y="16" fill="#fbbf24" font-weight="bold" font-size="11">🎯 ENTRY: ${{evt.leg}}</text>
              <text x="8" y="32" fill="#e2e8f0" font-size="10">${{evt.strike}} ${{evt.opt_type}} (${{evt.lots}}L @ ₹${{evt.entry_px}})</text>
            </g>
          `;
        }}
      }});

      // 6. Time Labels
      const tStep = Math.max(1, Math.floor(candles.length / 8));
      for (let i = 0; i < candles.length; i += tStep) {{
        const x = getX(i);
        html += `<text x="${{x}}" y="${{H - 12}}" fill="#6b7280" font-size="10" text-anchor="middle" font-family="monospace">${{candles[i].time}}</text>`;
      }}

      // Hover Crosshair Lines
      html += `<line id="c-crosshair-x" x1="0" y1="${{pad.top}}" x2="0" y2="${{H - pad.bottom}}" stroke="#9ca3af" stroke-width="1" stroke-dasharray="3 3" opacity="0" />`;
      html += `<line id="c-crosshair-y" x1="${{pad.left}}" y1="0" x2="${{W - pad.right}}" y2="0" stroke="#9ca3af" stroke-width="1" stroke-dasharray="3 3" opacity="0" />`;

      svg.innerHTML = html;

      // Mousemove tooltip
      svg.addEventListener('mousemove', (e) => {{
        const b = svg.getBoundingClientRect();
        const mx = e.clientX - b.left;
        const my = e.clientY - b.top;

        if (mx < pad.left || mx > W - pad.right) return;

        const ratio = (mx - pad.left) / plotW;
        const idx = Math.min(candles.length - 1, Math.max(0, Math.round(ratio * (candles.length - 1))));
        const c = candles[idx];

        // Update crosshairs
        const chX = document.getElementById('c-crosshair-x');
        const chY = document.getElementById('c-crosshair-y');
        if (chX && chY) {{
          chX.setAttribute('x1', mx); chX.setAttribute('x2', mx); chX.setAttribute('opacity', '0.7');
          chY.setAttribute('y1', my); chY.setAttribute('y2', my); chY.setAttribute('opacity', '0.7');
        }}

        const tip = document.getElementById('candle-tooltip');
        tip.classList.remove('hidden');
        tip.style.left = `${{Math.min(W - 230, Math.max(10, mx + 15))}}px`;
        tip.style.top = `${{Math.min(H - 220, Math.max(10, my - 20))}}px`;

        const isUp = c.close >= c.open;
        const pctChg = ((c.close - c.open) / c.open * 100).toFixed(2);
        tip.innerHTML = `
          <div class="font-bold text-white border-b border-gray-700 pb-1 flex justify-between">
            <span>⏱ ${{c.time}} (${{currentTF.toUpperCase()}})</span>
            <span class="${{isUp ? 'text-emerald-400' : 'text-rose-400'}}">${{isUp ? '+' : ''}}${{pctChg}}%</span>
          </div>
          <div class="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[11px] pt-1">
            <span>Open: <b class="text-gray-200">${{c.open}}</b></span>
            <span>High: <b class="text-emerald-400">${{c.high}}</b></span>
            <span>Low: <b class="text-rose-400">${{c.low}}</b></span>
            <span>Close: <b class="text-yellow-400">${{c.close}}</b></span>
          </div>
          <div class="border-t border-gray-800 pt-1 grid grid-cols-2 gap-x-3 gap-y-0.5 text-[10.5px]">
            <span class="text-orange-400">TWAP: ${{c.twap}}</span>
            <span class="text-cyan-400">UB (+1.5σ): ${{c.ub}}</span>
            <span class="text-red-400">Call Wall: ${{c.cw}}</span>
            <span class="text-emerald-400">Put Wall: ${{c.pw}}</span>
            <span class="text-cyan-300">PCR: ${{c.pcr}}</span>
            <span class="${{c.pnl >= 0 ? 'text-emerald-400' : 'text-rose-400'}} font-semibold">PnL: ₹${{c.pnl.toLocaleString()}}</span>
          </div>
        `;
      }});

      svg.addEventListener('mouseleave', () => {{
        document.getElementById('candle-tooltip').classList.add('hidden');
        const chX = document.getElementById('c-crosshair-x');
        const chY = document.getElementById('c-crosshair-y');
        if (chX) chX.setAttribute('opacity', '0');
        if (chY) chY.setAttribute('opacity', '0');
      }});

      renderPCRSubChart(candles);
    }}

    function renderPCRSubChart(candles) {{
      const svg = document.getElementById('pcr-sub-svg');
      const box = document.getElementById('pcr-box');
      const W = box.clientWidth || 1100;
      const H = box.clientHeight || 180;
      svg.setAttribute('viewBox', `0 0 ${{W}} ${{H}}`);

      if (candles.length === 0) return;

      const pad = {{ top: 15, right: 70, bottom: 25, left: 60 }};
      const plotW = W - pad.left - pad.right;
      const plotH = H - pad.top - pad.bottom;

      const maxImb = 0.6;
      const getX = (idx) => pad.left + (idx / Math.max(1, candles.length - 1)) * plotW;
      const getY = (val) => pad.top + plotH - (val / maxImb) * plotH;

      let html = '';

      // Gate lines
      const y020 = getY(0.20);
      const y025 = getY(0.25);
      html += `<line x1="${{pad.left}}" y1="${{y020}}" x2="${{W - pad.right}}" y2="${{y020}}" stroke="#06b6d4" stroke-width="1.5" stroke-dasharray="4 4" />`;
      html += `<text x="${{W - pad.right + 6}}" y="${{y020 + 3}}" fill="#06b6d4" font-size="10">0.20 (Breakout)</text>`;

      html += `<line x1="${{pad.left}}" y1="${{y025}}" x2="${{W - pad.right}}" y2="${{y025}}" stroke="#f59e0b" stroke-width="1.5" stroke-dasharray="4 4" />`;
      html += `<text x="${{W - pad.right + 6}}" y="${{y025 + 3}}" fill="#f59e0b" font-size="10">0.25 (MR Max)</text>`;

      // Imbalance path
      let d = '';
      candles.forEach((c, i) => {{
        const x = getX(i);
        const y = getY(c.pcr_imb);
        d += (d === '' ? `M ${{x}} ${{y}}` : ` L ${{x}} ${{y}}`);
      }});
      html += `<path d="${{d}}" stroke="#38bdf8" stroke-width="2" fill="none" />`;
      html += `<path d="${{d}} L ${{getX(candles.length - 1)}} ${{getY(0)}} L ${{getX(0)}} ${{getY(0)}} Z" fill="rgba(56, 189, 248, 0.08)" />`;

      svg.innerHTML = html;
    }}

    window.addEventListener('load', () => redrawChart());
    window.addEventListener('resize', () => redrawChart());
  </script>
</body>
</html>
"""
    artifact_path = "/Users/prana/.gemini/antigravity/brain/818db20f-2a7b-48b9-a0e3-69f236a0922e/nifty_candlestick_gamma_chart.html"
    with open(artifact_path, "w") as f:
        f.write(html_code)
    print(f"Artifact successfully written to: {artifact_path}")

if __name__ == "__main__":
    fetch_and_generate()
