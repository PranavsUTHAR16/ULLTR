#!/usr/bin/env python3
"""
Creates the dedicated Grafana Dashboard:
'NIFTY Candlestick Price Chart vs Gamma Walls, Rejection Zones & Bands'
Supports 1m / 3m / 5m / 15m timeframes with interactive dropdown.
"""

import json
import requests

GRAFANA_URL = "http://localhost:3000"
AUTH = ("admin", "admin")
DATASOURCE_UID = "afwb7g2h0j7cwf"  # ClickHouse Cloud
DASHBOARD_UID = "nifty-candlestick-gamma"

dashboard = {
    "dashboard": {
        "id": None,
        "uid": DASHBOARD_UID,
        "title": "NIFTY Spot Candlestick vs Gamma Walls, Rejection Zones, TWAP & Bands",
        "tags": ["nifty", "candlestick", "gamma_walls", "option_buying", "model_v8"],
        "timezone": "browser",
        "schemaVersion": 38,
        "version": 1,
        "refresh": "5s",
        "liveNow": True,
        "time": {
            "from": "now-6h",
            "to": "now"
        },
        "templating": {
            "list": [
                {
                    "name": "timeframe",
                    "type": "custom",
                    "label": "Candlestick Timeframe",
                    "query": "1m : 1 MINUTE, 3m : 3 MINUTE, 5m : 5 MINUTE, 15m : 15 MINUTE",
                    "current": {
                        "text": "5m",
                        "value": "5 MINUTE",
                        "selected": True
                    },
                    "options": [
                        {"text": "1m", "value": "1 MINUTE", "selected": False},
                        {"text": "3m", "value": "3 MINUTE", "selected": False},
                        {"text": "5m", "value": "5 MINUTE", "selected": True},
                        {"text": "15m", "value": "15 MINUTE", "selected": False}
                    ],
                    "hide": 0,
                    "skipUrlSync": False
                }
            ]
        },
        "annotations": {
            "list": [
                {
                    "builtIn": 1,
                    "datasource": {"type": "grafana", "uid": "-- Grafana --"},
                    "enable": True,
                    "hide": True,
                    "name": "Annotations & Alerts",
                    "type": "dashboard"
                },
                {
                    "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                    "enable": True,
                    "hide": False,
                    "iconColor": "#F59E0B",
                    "name": "Option Buying Trade Executions",
                    "rawQuery": """
SELECT 
    min(timestamp) AS time,
    concat('ENTRY: ', leg_type, ' ', option_type, ' ', toString(strike), ' (', toString(lots), 'L @ ₹', toString(round(entry_price, 1)), ')') AS text,
    'ENTRY' AS tags
FROM default.strategy_trades
WHERE model_id = 'OPTION_BUYING' AND date = today()
GROUP BY symbol, strike, option_type, leg_type, lots, entry_price
UNION ALL
SELECT 
    max(timestamp) AS time,
    concat('EXIT: ', leg_type, ' ', option_type, ' ', toString(strike), ' [', status, '] PnL: ₹', toString(round(argMax(pnl, timestamp), 0))) AS text,
    status AS tags
FROM default.strategy_trades
WHERE model_id = 'OPTION_BUYING' AND date = today() AND status != 'OPEN'
GROUP BY symbol, strike, option_type, leg_type, lots, entry_price, status
                    """
                }
            ]
        },
        "panels": [
            # Row 1: KPI Stat Cards
            {
                "id": 1,
                "title": "NIFTY Spot Price",
                "type": "stat",
                "gridPos": {"x": 0, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(spot_price, 2) AS \"NIFTY Spot\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "decimals": 2,
                        "color": {"mode": "fixed", "fixedColor": "yellow"}
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            {
                "id": 2,
                "title": "Expanding TWAP",
                "type": "stat",
                "gridPos": {"x": 4, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(spot_twap, 2) AS \"Expanding TWAP\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "decimals": 2,
                        "color": {"mode": "fixed", "fixedColor": "orange"}
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            {
                "id": 3,
                "title": "Call Wall (Resistance)",
                "type": "stat",
                "gridPos": {"x": 8, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(call_wall, 0) AS \"Call Wall\", round(call_wall - 20, 0) AS \"Rejection Zone\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) AND (call_wall > 0) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "decimals": 0,
                        "color": {"mode": "fixed", "fixedColor": "red"}
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "none"
                }
            },
            {
                "id": 4,
                "title": "Put Wall (Support)",
                "type": "stat",
                "gridPos": {"x": 12, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(put_wall, 0) AS \"Put Wall\", round(put_wall + 20, 0) AS \"Bounce Zone\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) AND (put_wall > 0) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "decimals": 0,
                        "color": {"mode": "fixed", "fixedColor": "green"}
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "none"
                }
            },
            {
                "id": 5,
                "title": "Active Position & Sizing",
                "type": "stat",
                "gridPos": {"x": 16, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, concat(toString(strike), ' ', option_type, ' (', toString(lots), 'L @ ₹', toString(round(entry_price, 1)), ')') AS \"Active Position\" FROM default.strategy_trades WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp DESC LIMIT 1",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "color": {"mode": "fixed", "fixedColor": "yellow"}
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "none"
                }
            },
            {
                "id": 6,
                "title": "Option Buying Live PnL",
                "type": "stat",
                "gridPos": {"x": 20, "y": 0, "w": 4, "h": 3},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "decimals": 2,
                        "color": {"mode": "thresholds"},
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "red", "value": None},
                                {"color": "green", "value": 0}
                            ]
                        }
                    }
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"]},
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },

            # Row 2: Master Candlestick Panel with Gamma Walls & Bands Overlays
            {
                "id": 7,
                "title": "NIFTY Spot Candlesticks (${timeframe:text}) vs Gamma Walls, Rejection Zones, TWAP & ±1.5σ Bands",
                "description": "Candlestick price action aggregated dynamically by the selected timeframe ($timeframe). Overlays: Expanding TWAP (Orange dashed), Upper Band +1.5σ (Cyan), Lower Band -1.5σ (Purple), Call Wall (Red step), CW-20 Rejection Zone (Coral dashed), Put Wall (Green step), PW+20 Bounce Zone (Mint dashed).",
                "type": "candlestick",
                "gridPos": {"x": 0, "y": 3, "w": 24, "h": 16},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": """
WITH raw_agg AS (
    SELECT 
        toStartOfInterval(timestamp, INTERVAL ${timeframe:raw}) AS time,
        argMin(spot_price, timestamp) AS o,
        max(spot_price) AS h,
        min(spot_price) AS l,
        argMax(spot_price, timestamp) AS c,
        argMax(spot_twap, timestamp) AS tw,
        argMax(upper_band, timestamp) AS u_band,
        argMax(lower_band, timestamp) AS l_band,
        argMax(call_wall, timestamp) AS c_wall,
        argMax(put_wall, timestamp) AS p_wall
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
    round(tw, 2) AS "Expanding TWAP",
    round(u_band, 2) AS "Upper Band (+1.5σ Breakout)",
    round(l_band, 2) AS "Lower Band (-1.5σ Breakout)",
    if(c_wall > 0, round(c_wall, 2), null) AS "Call Wall (Resistance)",
    if(c_wall > 0, round(c_wall - 20, 2), null) AS "Call Wall Rejection Zone (CW-20)",
    if(p_wall > 0, round(p_wall, 2), null) AS "Put Wall (Support)",
    if(p_wall > 0, round(p_wall + 20, 2), null) AS "Put Wall Bounce Zone (PW+20)"
FROM raw_agg
ORDER BY time ASC
                        """,
                        "refId": "A"
                    }
                ],
                "options": {
                    "mode": "candles",
                    "candleStyle": "candles",
                    "colors": {
                        "up": "#10b981",
                        "down": "#ef4444",
                        "flat": "#9ca3af"
                    },
                    "fields": {
                        "open": "open",
                        "high": "high",
                        "low": "low",
                        "close": "close"
                    },
                    "include": {
                        "open": True,
                        "high": True,
                        "low": True,
                        "close": True
                    }
                },
                "fieldConfig": {
                    "defaults": {
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "linear",
                            "lineWidth": 2,
                            "fillOpacity": 0
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Expanding TWAP"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "orange"}},
                                {"id": "custom.lineWidth", "value": 2},
                                {"id": "custom.lineStyle", "value": {"dash": [6, 4], "fill": "dash"}}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Upper Band (+1.5σ Breakout)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "cyan"}},
                                {"id": "custom.lineWidth", "value": 1.5}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Lower Band (-1.5σ Breakout)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "purple"}},
                                {"id": "custom.lineWidth", "value": 1.5}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Call Wall (Resistance)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}},
                                {"id": "custom.lineWidth", "value": 2},
                                {"id": "custom.lineInterpolation", "value": "stepAfter"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Call Wall Rejection Zone (CW-20)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#f87171"}},
                                {"id": "custom.lineWidth", "value": 1},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 3], "fill": "dash"}},
                                {"id": "custom.lineInterpolation", "value": "stepAfter"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Put Wall (Support)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}},
                                {"id": "custom.lineWidth", "value": 2},
                                {"id": "custom.lineInterpolation", "value": "stepAfter"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Put Wall Bounce Zone (PW+20)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#34d399"}},
                                {"id": "custom.lineWidth", "value": 1},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 3], "fill": "dash"}},
                                {"id": "custom.lineInterpolation", "value": "stepAfter"}
                            ]
                        }
                    ]
                }
            },

            # Row 3: Gamma Wall Channel Spread & PCR Imbalance Regime
            {
                "id": 8,
                "title": "Gamma Wall Channel Spread (Min 150 pt Filter) & PCR Imbalance Regime",
                "description": "Left Y-Axis: Gamma Wall Spread (CW - PW). Must be >= 150 pts for Mean Reversion trades. Right Y-Axis: PCR Imbalance |PCR - 1|. Must be >= 0.20 for Breakouts, < 0.25 for Mean Reversion.",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 19, "w": 16, "h": 7},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": """
SELECT 
    timestamp AS time,
    if(call_wall > 0 and put_wall > 0, round(call_wall - put_wall, 2), null) AS "Gamma Wall Spread (CW - PW)",
    150.0 AS "Min MR Spread Threshold (150 pts)",
    round(pcr, 4) AS "PCR (PE OI / CE OI)",
    round(abs(pcr - 1.0), 4) AS "PCR Imbalance (|PCR - 1|)",
    0.20 AS "Breakout Imbalance Threshold (0.20)",
    0.25 AS "Max MR Cutoff (0.25)"
FROM default.strategy_tick_pnl
WHERE (model_id = 'OPTION_BUYING') AND (date = today())
ORDER BY timestamp ASC
                        """,
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "linear",
                            "lineWidth": 1.5,
                            "fillOpacity": 0
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Gamma Wall Spread (CW - PW)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#a855f7"}},
                                {"id": "custom.lineWidth", "value": 2.5},
                                {"id": "custom.axisPlacement", "value": "left"},
                                {"id": "unit", "value": "none"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Min MR Spread Threshold (150 pts)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}},
                                {"id": "custom.lineWidth", "value": 1.5},
                                {"id": "custom.lineStyle", "value": {"dash": [8, 4], "fill": "dash"}},
                                {"id": "custom.axisPlacement", "value": "left"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "PCR Imbalance (|PCR - 1|)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#38bdf8"}},
                                {"id": "custom.lineWidth", "value": 2},
                                {"id": "custom.axisPlacement", "value": "right"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Breakout Imbalance Threshold (0.20)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#06b6d4"}},
                                {"id": "custom.lineWidth", "value": 1.5},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 4], "fill": "dash"}},
                                {"id": "custom.axisPlacement", "value": "right"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Max MR Cutoff (0.25)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#f59e0b"}},
                                {"id": "custom.lineWidth", "value": 1.5},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 4], "fill": "dash"}},
                                {"id": "custom.axisPlacement", "value": "right"}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "PCR (PE OI / CE OI)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "#6ee7b7"}},
                                {"id": "custom.lineWidth", "value": 1},
                                {"id": "custom.axisPlacement", "value": "right"}
                            ]
                        }
                    ]
                }
            },

            # Row 3 right: Option Buying PnL Evolution
            {
                "id": 9,
                "title": "Option Buying Tick PnL Trajectory",
                "type": "timeseries",
                "gridPos": {"x": 16, "y": 19, "w": 8, "h": 7},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "color": {"mode": "thresholds"},
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "red", "value": None},
                                {"color": "green", "value": 0}
                            ]
                        },
                        "custom": {
                            "drawStyle": "line",
                            "fillOpacity": 20
                        }
                    }
                }
            },

            # Row 4: Trade Log Table
            {
                "id": 10,
                "title": "Option Buying Trade Executions & Leg Tracking",
                "type": "table",
                "gridPos": {"x": 0, "y": 26, "w": 24, "h": 6},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": """
SELECT 
    timestamp AS "Execution Time",
    leg_type AS "Engine Signal",
    strike AS "Strike",
    option_type AS "Type",
    lots AS "Lots (2-20)",
    round(entry_price, 2) AS "Entry (₹)",
    round(current_price, 2) AS "LTP (₹)",
    round(spot_entry_price, 2) AS "Spot at Entry",
    status AS "Status",
    round(pnl, 2) AS "PnL (₹)"
FROM default.strategy_trades
WHERE model_id = 'OPTION_BUYING' AND date = today()
ORDER BY timestamp DESC
                        """,
                        "refId": "A"
                    }
                ]
            }
        ]
    },
    "overwrite": True
}

def main():
    print(f"Deploying Candlestick Dashboard to {GRAFANA_URL}...")
    res = requests.post(
        f"{GRAFANA_URL}/api/dashboards/db",
        headers={"Content-Type": "application/json"},
        auth=AUTH,
        json=dashboard
    )
    if res.status_code == 200:
        result = res.json()
        print(" Dashboard successfully created/updated!")
        print(f"URL: {GRAFANA_URL}{result.get('url')}")
    else:
        print(f"❌ Error {res.status_code}: {res.text}")

if __name__ == "__main__":
    main()
