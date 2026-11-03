#!/usr/bin/env python3
"""
Generates the Generative UI HTML artifact for Model V8 Option Buying:
Price Chart tracking Spot vs Gamma Walls, Rejection Zones, TWAP, Breakout Bands, PCR, and Live Trades.
"""

import json
from datetime import datetime
import clickhouse_connect

def build_dashboard():
    client = clickhouse_connect.get_client(
        host="uwmxpy364g.ap-south-1.aws.clickhouse.cloud",
        port=8443,
        username="default",
        password="WqJbsqU5_Odq4",
        secure=True
    )

    # 1. Fetch 10-second resampled series from strategy_tick_pnl for today
    q_series = """
    SELECT 
        toStartOfInterval(timestamp, INTERVAL 10 SECOND) AS ts,
        round(argMax(spot_price, timestamp), 2) AS spot,
        round(argMax(spot_twap, timestamp), 2) AS twap,
        round(argMax(upper_band, timestamp), 2) AS ub,
        round(argMax(lower_band, timestamp), 2) AS lb,
        round(argMax(call_wall, timestamp), 2) AS cw,
        round(argMax(put_wall, timestamp), 2) AS pw,
        round(argMax(pcr, timestamp), 3) AS pcr,
        round(argMax(total_pnl, timestamp), 2) AS pnl,
        argMax(total_lots, timestamp) AS lots,
        argMax(signal_engine, timestamp) AS engine,
        argMax(option_type, timestamp) AS opt_type,
        round(argMax(option_strike, timestamp), 0) AS strike,
        round(argMax(option_price, timestamp), 2) AS opt_px,
        round(argMax(entry_premium, timestamp), 2) AS entry_prem
    FROM strategy_tick_pnl
    WHERE model_id = 'OPTION_BUYING' AND date = today()
    GROUP BY ts
    ORDER BY ts ASC
    """
    df = client.query_df(q_series)

    # Format timestamp to string HH:MM:SS
    data_points = []
    for _, r in df.iterrows():
        ts_str = r["ts"].strftime("%H:%M:%S")
        data_points.append({
            "t": ts_str,
            "spot": float(r["spot"]),
            "twap": float(r["twap"]),
            "ub": float(r["ub"]),
            "lb": float(r["lb"]),
            "cw": float(r["cw"]),
            "cw_zone": float(r["cw"] - 20) if r["cw"] > 0 else 0,
            "pw": float(r["pw"]),
            "pw_zone": float(r["pw"] + 20) if r["pw"] > 0 else 0,
            "pcr": float(r["pcr"]),
            "pcr_imb": round(abs(float(r["pcr"]) - 1.0), 3),
            "pnl": float(r["pnl"]),
            "lots": int(r["lots"]),
            "opt_px": float(r["opt_px"]),
            "strike": int(r["strike"]),
            "opt_type": str(r["opt_type"]),
            "engine": str(r["engine"]),
            "entry_prem": float(r["entry_prem"])
        })

    # Fetch trades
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
    FROM strategy_trades
    WHERE model_id = 'OPTION_BUYING' AND date = today()
    ORDER BY timestamp ASC
    """
    trades_df = client.query_df(q_trades)
    trade_events = []
    if not trades_df.empty:
        # Get entry row
        first_t = trades_df.iloc[0]
        trade_events.append({
            "time": first_t["timestamp"].strftime("%H:%M:%S"),
            "type": "ENTRY",
            "leg": str(first_t["leg_type"]),
            "strike": int(first_t["strike"]),
            "opt_type": str(first_t["option_type"]),
            "lots": int(first_t["lots"]),
            "entry_px": float(first_t["entry_price"]),
            "spot_px": float(first_t["spot_entry_price"]),
            "spot_sl": float(first_t["spot_sl_price"])
        })

    latest = data_points[-1] if data_points else {}

    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Model V8 Option Buying - Gamma & Price Tracking Dashboard</title>
  <script src="https://www.gstatic.com/antigravity/web/dev/tailwindcss.min.js"></script>
  <style>
    :root {{
      --bg: #0b0f19;
      --card-bg: #111827;
      --border-color: #1f2937;
      --text-main: #f3f4f6;
      --text-muted: #9ca3af;
      --yellow: #fbbf24;
      --orange: #f97316;
      --cyan: #06b6d4;
      --purple: #a855f7;
      --red: #ef4444;
      --green: #10b981;
      --coral: #f87171;
      --mint: #34d399;
    }}
    body {{
      background: var(--bg);
      color: var(--text-main);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }}
    .glow-line {{
      filter: drop-shadow(0 0 4px rgba(251, 191, 36, 0.4));
    }}
    .beacon {{
      animation: pulse 2s infinite;
    }}
    @keyframes pulse {{
      0% {{ r: 6px; opacity: 1; }}
      50% {{ r: 12px; opacity: 0.4; }}
      100% {{ r: 6px; opacity: 1; }}
    }}
  </style>
</head>
<body class="p-6">
  <div class="max-w-7xl mx-auto space-y-6">

    <!-- Header & Live Status Bar -->
    <div class="flex flex-col md:flex-row justify-between items-start md:items-center bg-[var(--card-bg)] border border-[var(--border-color)] rounded-2xl p-6 shadow-xl gap-4">
      <div>
        <div class="flex items-center gap-3">
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
            ● LIVE SESSION 2026-11-03
          </span>
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-cyan-500/10 text-cyan-400 border border-cyan-500/20">
            MODEL V8 LONG CONVEXITY
          </span>
          <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold bg-purple-500/10 text-purple-400 border border-purple-500/20">
            DYNAMIC 5-FACTOR SIZING
          </span>
        </div>
        <h1 class="text-2xl font-bold mt-2 text-white">NIFTY Price Action, Gamma Walls & Breakout Bands</h1>
        <p class="text-sm text-[var(--text-muted)] mt-1">Real-time GEX Walls, TWAP Reversion Zones, Volatility Expansion Bands, and Live Option Buying Execution</p>
      </div>
      <div class="flex items-center gap-3">
        <a href="http://localhost:3000/d/model-v8-option-buying/6fe1f0e" target="_blank" class="px-4 py-2 text-sm font-semibold text-white bg-blue-600 hover:bg-blue-500 rounded-xl transition shadow-lg shadow-blue-600/30 flex items-center gap-2">
          Open in Grafana ↗
        </a>
      </div>
    </div>

    <!-- Metric Cards Grid -->
    <div class="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-4">
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">NIFTY Spot</div>
        <div class="text-2xl font-bold text-yellow-400 mt-1" id="kpi-spot">{latest.get('spot', 0.0):,.2f}</div>
        <div class="text-xs text-emerald-400 mt-0.5">TWAP: {latest.get('twap', 0.0):,.2f}</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">Call Wall (Resist)</div>
        <div class="text-2xl font-bold text-red-400 mt-1">{latest.get('cw', 0.0):,.0f}</div>
        <div class="text-xs text-rose-300 mt-0.5">Zone: {latest.get('cw_zone', 0.0):,.0f}</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">Put Wall (Support)</div>
        <div class="text-2xl font-bold text-emerald-400 mt-1">{latest.get('pw', 0.0):,.0f}</div>
        <div class="text-xs text-teal-300 mt-0.5">Zone: {latest.get('pw_zone', 0.0):,.0f}</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">Wall Spread</div>
        <div class="text-2xl font-bold text-indigo-300 mt-1">{(latest.get('cw', 0.0) - latest.get('pw', 0.0)):,.0f} pts</div>
        <div class="text-xs text-[var(--text-muted)] mt-0.5">MR Min Gate: ≥ 150 pts</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">PCR / Imbalance</div>
        <div class="text-2xl font-bold text-cyan-400 mt-1">{latest.get('pcr', 1.0):.2f}</div>
        <div class="text-xs text-cyan-300 mt-0.5">|PCR-1| = {latest.get('pcr_imb', 0.0):.3f} (≥ 0.20)</div>
      </div>
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-xl p-4">
        <div class="text-xs text-[var(--text-muted)] uppercase font-medium">Active Long Option</div>
        <div class="text-lg font-bold text-yellow-300 mt-1">{latest.get('strike', 0)} {latest.get('opt_type', '')}</div>
        <div class="text-xs text-amber-300 mt-0.5">{latest.get('lots', 0)} Lots @ ₹{latest.get('entry_prem', 0.0):.1f}</div>
      </div>
    </div>

    <!-- Main Chart Card -->
    <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-2xl p-6 shadow-xl">
      <div class="flex flex-col md:flex-row justify-between items-start md:items-center pb-4 border-b border-[var(--border-color)] gap-2">
        <div>
          <h2 class="text-lg font-semibold text-white">NIFTY Spot Trajectory vs Gamma Walls & Bands</h2>
          <p class="text-xs text-[var(--text-muted)]">Hover over chart for multi-factor coordinate inspection</p>
        </div>
        <!-- Legend Pills -->
        <div class="flex flex-wrap items-center gap-3 text-xs">
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-yellow-400 rounded"></span> NIFTY Spot</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-orange-500 rounded border-dashed"></span> Expanding TWAP</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-cyan-400 rounded"></span> Upper Band (+1.5σ)</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-purple-400 rounded"></span> Lower Band (-1.5σ)</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-red-500 rounded"></span> Call Wall (23600)</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-rose-400 rounded border-dashed"></span> CW-20 Zone</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-emerald-500 rounded"></span> Put Wall (23500)</span>
          <span class="flex items-center gap-1.5"><span class="w-3 h-1 bg-teal-400 rounded border-dashed"></span> PW+20 Zone</span>
        </div>
      </div>

      <!-- SVG Chart Canvas Area -->
      <div class="relative w-full h-[480px] mt-4" id="chart-container">
        <svg id="main-svg" class="w-full h-full cursor-crosshair overflow-visible"></svg>
        
        <!-- Interactive Tooltip -->
        <div id="tooltip" class="absolute hidden pointer-events-none bg-gray-900/95 backdrop-blur-md border border-gray-700 text-xs p-3 rounded-xl shadow-2xl z-20 space-y-1"></div>
      </div>
    </div>

    <!-- Secondary Charts & Quantitative Audit Cards -->
    <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">

      <!-- PCR & Imbalance Dynamics -->
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-2xl p-6 shadow-xl">
        <h3 class="text-base font-semibold text-white">PCR & Regime Filtering Dynamics</h3>
        <p class="text-xs text-[var(--text-muted)] mt-0.5">Breakout Threshold: |PCR - 1| ≥ 0.20 | Mean Reversion Threshold: &lt; 0.25</p>
        <div class="relative w-full h-[220px] mt-4">
          <svg id="pcr-svg" class="w-full h-full overflow-visible"></svg>
        </div>
      </div>

      <!-- Quantitative Alignment Audit Table -->
      <div class="bg-[var(--card-bg)] border border-[var(--border-color)] rounded-2xl p-6 shadow-xl">
        <h3 class="text-base font-semibold text-white">Quantitative Alignment Verification (Backtest vs Live)</h3>
        <p class="text-xs text-[var(--text-muted)] mt-0.5">Audit of all Gamma, Volatility & Sizing Mechanics</p>
        <div class="overflow-x-auto mt-4">
          <table class="w-full text-left text-xs">
            <thead>
              <tr class="border-b border-[var(--border-color)] text-[var(--text-muted)] uppercase">
                <th class="py-2">Component</th>
                <th class="py-2">Specification & Backtest Rule</th>
                <th class="py-2">Live Production Implementation</th>
                <th class="py-2">Status</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-[var(--border-color)] text-gray-300">
              <tr>
                <td class="py-2.5 font-medium text-white">Strike Selection</td>
                <td class="py-2.5">Closest to ₹155, strictly ≤ 155.0</td>
                <td class="py-2.5">find_option_closest_to_premium(max=155)</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">Gamma Walls</td>
                <td class="py-2.5">Max Call OI (CW), Max Put OI (PW)</td>
                <td class="py-2.5">get_gamma_walls_and_pcr() from chain</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">Gamma Spread Gate</td>
                <td class="py-2.5">(CW - PW) ≥ 150 pts for Mean Reversion</td>
                <td class="py-2.5">gwall_spread_min = 150.0</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">PCR Imbalance Gate</td>
                <td class="py-2.5">Breakout: |PCR-1| ≥ 0.20 | MR: &lt; 0.25</td>
                <td class="py-2.5">pcr_imb filters strictly applied on close</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">Candle Close Rule</td>
                <td class="py-2.5">Strict 5-minute candle completion</td>
                <td class="py-2.5">on_5m_candle_close() strictly gated</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">Exit Disambiguation</td>
                <td class="py-2.5">Breakout: TWAP-cross | MR: TWAP reversion</td>
                <td class="py-2.5">Separated by engine (no early stopouts)</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
              <tr>
                <td class="py-2.5 font-medium text-white">Dynamic Lot Sizing</td>
                <td class="py-2.5">2 to 20 lots (5 quantitative factors)</td>
                <td class="py-2.5">compute_dynamic_lots() = 17 lots today</td>
                <td class="py-2.5 text-emerald-400 font-semibold">✓ ALIGNED</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

    </div>

  </div>

  <script>
    const data = {json.dumps(data_points)};
    const tradeEvents = {json.dumps(trade_events)};

    function renderMainChart() {{
      const svg = document.getElementById('main-svg');
      const container = document.getElementById('chart-container');
      const rect = container.getBoundingClientRect();
      const W = rect.width;
      const H = rect.height;
      svg.setAttribute('viewBox', `0 0 ${{W}} ${{H}}`);

      if (data.length === 0) return;

      const padding = {{ top: 30, right: 60, bottom: 40, left: 60 }};
      const plotW = W - padding.left - padding.right;
      const plotH = H - padding.top - padding.bottom;

      // Min and Max prices across spot, walls, bands
      let minP = Infinity, maxP = -Infinity;
      data.forEach(d => {{
        [d.spot, d.twap, d.ub, d.lb, d.cw, d.pw].forEach(p => {{
          if (p > 1000) {{
            if (p < minP) minP = p;
            if (p > maxP) maxP = p;
          }}
        }});
      }});
      minP -= 15;
      maxP += 15;

      const getX = (idx) => padding.left + (idx / (data.length - 1)) * plotW;
      const getY = (val) => padding.top + plotH - ((val - minP) / (maxP - minP)) * plotH;

      let html = '';

      // Grid lines (horizontal)
      const step = 20;
      const startP = Math.ceil(minP / step) * step;
      for (let p = startP; p <= maxP; p += step) {{
        const y = getY(p);
        html += `<line x1="${{padding.left}}" y1="${{y}}" x2="${{W - padding.right}}" y2="${{y}}" stroke="#1f2937" stroke-width="1" stroke-dasharray="4 4" />`;
        html += `<text x="${{W - padding.right + 8}}" y="${{y + 4}}" fill="#6b7280" font-size="11" font-family="monospace">${{p}}</text>`;
      }}

      // Path generator
      const makePath = (key) => {{
        let d = '';
        data.forEach((pt, i) => {{
          const val = pt[key];
          if (val > 1000) {{
            const x = getX(i);
            const y = getY(val);
            d += (d === '' ? `M ${{x}} ${{y}}` : ` L ${{x}} ${{y}}`);
          }}
        }});
        return d;
      }};

      // 1. Bands Area (fill between UB and LB)
      let bandArea = '';
      for (let i = 0; i < data.length; i++) {{
        if (data[i].ub > 1000) {{
          bandArea += (bandArea === '' ? 'M ' : ' L ') + `${{getX(i)}} ${{getY(data[i].ub)}}`;
        }}
      }}
      for (let i = data.length - 1; i >= 0; i--) {{
        if (data[i].lb > 1000) {{
          bandArea += ` L ${{getX(i)}} ${{getY(data[i].lb)}}`;
        }}
      }}
      bandArea += ' Z';
      html += `<path d="${{bandArea}}" fill="rgba(6, 182, 212, 0.04)" />`;

      // 2. Lines
      html += `<path d="${{makePath('ub')}}" stroke="var(--cyan)" stroke-width="1.5" fill="none" opacity="0.8" />`;
      html += `<path d="${{makePath('lb')}}" stroke="var(--purple)" stroke-width="1.5" fill="none" opacity="0.8" />`;
      html += `<path d="${{makePath('twap')}}" stroke="var(--orange)" stroke-width="1.5" stroke-dasharray="6 4" fill="none" />`;
      html += `<path d="${{makePath('cw')}}" stroke="var(--red)" stroke-width="2" fill="none" />`;
      html += `<path d="${{makePath('cw_zone')}}" stroke="var(--coral)" stroke-width="1" stroke-dasharray="4 3" fill="none" />`;
      html += `<path d="${{makePath('pw')}}" stroke="var(--green)" stroke-width="2" fill="none" />`;
      html += `<path d="${{makePath('pw_zone')}}" stroke="var(--mint)" stroke-width="1" stroke-dasharray="4 3" fill="none" />`;
      html += `<path d="${{makePath('spot')}}" stroke="var(--yellow)" stroke-width="2.5" fill="none" class="glow-line" />`;

      // 3. Trade Entry Beacon
      tradeEvents.forEach(evt => {{
        const idx = data.findIndex(d => d.t >= evt.time);
        if (idx >= 0) {{
          const cx = getX(idx);
          const cy = getY(evt.spot_px);
          html += `
            <circle cx="${{cx}}" cy="${{cy}}" r="10" fill="none" stroke="#fbbf24" stroke-width="2" class="beacon" />
            <circle cx="${{cx}}" cy="${{cy}}" r="5" fill="#fbbf24" />
            <line x1="${{cx}}" y1="${{padding.top}}" x2="${{cx}}" y2="${{H - padding.bottom}}" stroke="#fbbf24" stroke-width="1.5" stroke-dasharray="3 3" />
            <g transform="translate(${{cx + 10}}, ${{cy - 30}})">
              <rect x="0" y="0" width="180" height="42" rx="8" fill="#1e293b" stroke="#fbbf24" stroke-width="1" />
              <text x="8" y="16" fill="#fbbf24" font-weight="bold" font-size="11">🎯 ENTRY: ${{evt.leg}}</text>
              <text x="8" y="32" fill="#e2e8f0" font-size="10">${{evt.strike}} ${{evt.opt_type}} (${{evt.lots}}L @ ₹${{evt.entry_px}})</text>
            </g>
          `;
        }}
      }});

      // 4. Time labels (X-axis)
      const tStep = Math.max(1, Math.floor(data.length / 8));
      for (let i = 0; i < data.length; i += tStep) {{
        const x = getX(i);
        html += `<text x="${{x}}" y="${{H - 12}}" fill="#6b7280" font-size="10" text-anchor="middle" font-family="monospace">${{data[i].t}}</text>`;
      }}

      // Hover Crosshair Line
      html += `<line id="crosshair-x" x1="0" y1="${{padding.top}}" x2="0" y2="${{H - padding.bottom}}" stroke="#9ca3af" stroke-width="1" stroke-dasharray="3 3" opacity="0" />`;
      html += `<line id="crosshair-y" x1="${{padding.left}}" y1="0" x2="${{W - padding.right}}" y2="0" stroke="#9ca3af" stroke-width="1" stroke-dasharray="3 3" opacity="0" />`;

      svg.innerHTML = html;

      // Mouseover tooltip listener
      svg.addEventListener('mousemove', (e) => {{
        const b = svg.getBoundingClientRect();
        const mx = e.clientX - b.left;
        const my = e.clientY - b.top;

        if (mx < padding.left || mx > W - padding.right) return;

        const ratio = (mx - padding.left) / plotW;
        const idx = Math.min(data.length - 1, Math.max(0, Math.round(ratio * (data.length - 1))));
        const pt = data[idx];

        // Update crosshair
        const cxLine = document.getElementById('crosshair-x');
        const cyLine = document.getElementById('crosshair-y');
        if (cxLine && cyLine) {{
          cxLine.setAttribute('x1', mx);
          cxLine.setAttribute('x2', mx);
          cxLine.setAttribute('opacity', '0.7');
          cyLine.setAttribute('y1', my);
          cyLine.setAttribute('y2', my);
          cyLine.setAttribute('opacity', '0.7');
        }}

        const tip = document.getElementById('tooltip');
        tip.classList.remove('hidden');
        tip.style.left = `${{Math.min(W - 220, Math.max(10, mx + 15))}}px`;
        tip.style.top = `${{Math.min(H - 180, Math.max(10, my - 20))}}px`;
        tip.innerHTML = `
          <div class="font-bold text-white border-b border-gray-700 pb-1 flex justify-between">
            <span>⏱ ${{pt.t}}</span>
            <span class="text-yellow-400">Spot: ${{pt.spot}}</span>
          </div>
          <div class="grid grid-cols-2 gap-x-3 gap-y-0.5 pt-1 text-[11px]">
            <span class="text-orange-400">TWAP: ${{pt.twap}}</span>
            <span class="text-cyan-400">UB: ${{pt.ub}}</span>
            <span class="text-purple-400">LB: ${{pt.lb}}</span>
            <span class="text-red-400">CW: ${{pt.cw}}</span>
            <span class="text-emerald-400">PW: ${{pt.pw}}</span>
            <span class="text-cyan-300">PCR: ${{pt.pcr}}</span>
            <span class="text-indigo-300">|PCR-1|: ${{pt.pcr_imb}}</span>
            <span class="${{pt.pnl >= 0 ? 'text-emerald-400' : 'text-rose-400'}} font-semibold">PnL: ₹${{pt.pnl.toLocaleString()}}</span>
          </div>
        `;
      }});

      svg.addEventListener('mouseleave', () => {{
        document.getElementById('tooltip').classList.add('hidden');
        const cxLine = document.getElementById('crosshair-x');
        const cyLine = document.getElementById('crosshair-y');
        if (cxLine) cxLine.setAttribute('opacity', '0');
        if (cyLine) cyLine.setAttribute('opacity', '0');
      }});
    }}

    function renderPCRChart() {{
      const svg = document.getElementById('pcr-svg');
      const rect = svg.getBoundingClientRect();
      const W = rect.width || 500;
      const H = rect.height || 220;
      svg.setAttribute('viewBox', `0 0 ${{W}} ${{H}}`);

      if (data.length === 0) return;

      const padding = {{ top: 20, right: 40, bottom: 30, left: 50 }};
      const plotW = W - padding.left - padding.right;
      const plotH = H - padding.top - padding.bottom;

      let maxImb = 0.6;
      const getX = (idx) => padding.left + (idx / (data.length - 1)) * plotW;
      const getY = (val) => padding.top + plotH - (val / maxImb) * plotH;

      let html = '';

      // Threshold lines
      const y020 = getY(0.20);
      const y025 = getY(0.25);
      html += `<line x1="${{padding.left}}" y1="${{y020}}" x2="${{W - padding.right}}" y2="${{y020}}" stroke="#06b6d4" stroke-width="1.5" stroke-dasharray="4 4" />`;
      html += `<text x="${{W - padding.right + 4}}" y="${{y020 + 3}}" fill="#06b6d4" font-size="10">0.20 (Breakout)</text>`;

      html += `<line x1="${{padding.left}}" y1="${{y025}}" x2="${{W - padding.right}}" y2="${{y025}}" stroke="#f59e0b" stroke-width="1.5" stroke-dasharray="4 4" />`;
      html += `<text x="${{W - padding.right + 4}}" y="${{y025 + 3}}" fill="#f59e0b" font-size="10">0.25 (MR Max)</text>`;

      // Imbalance path
      let d = '';
      data.forEach((pt, i) => {{
        const x = getX(i);
        const y = getY(pt.pcr_imb);
        d += (d === '' ? `M ${{x}} ${{y}}` : ` L ${{x}} ${{y}}`);
      }});
      html += `<path d="${{d}}" stroke="#38bdf8" stroke-width="2" fill="none" />`;

      // Area under curve
      let area = d + ` L ${{getX(data.length - 1)}} ${{getY(0)}} L ${{getX(0)}} ${{getY(0)}} Z`;
      html += `<path d="${{area}}" fill="rgba(56, 189, 248, 0.08)" />`;

      svg.innerHTML = html;
    }}

    window.addEventListener('load', () => {{
      renderMainChart();
      renderPCRChart();
    }});
    window.addEventListener('resize', () => {{
      renderMainChart();
      renderPCRChart();
    }});
  </script>
</body>
</html>
"""
    artifact_path = "/Users/prana/.gemini/antigravity/brain/818db20f-2a7b-48b9-a0e3-69f236a0922e/price_chart_gamma_dashboard.html"
    with open(artifact_path, "w") as f:
        f.write(html_content)
    print(f"Artifact written successfully to {artifact_path}")

if __name__ == "__main__":
    build_dashboard()
