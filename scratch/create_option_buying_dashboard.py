#!/usr/bin/env python3
"""
Creates the dedicated Model V8 Option Buying Grafana Dashboard via Grafana HTTP API.
"""

import json
import requests

GRAFANA_URL = "http://localhost:3000"
AUTH = ("admin", "admin")
DATASOURCE_UID = "effguuyynorggf"

dashboard = {
    "dashboard": {
        "id": None,
        "uid": "model-v8-option-buying",
        "title": "Model V8 - Volatility Option Buying (Long Convexity Engine)",
        "tags": ["option_buying", "convexity", "model_v8", "nifty", "quant"],
        "timezone": "browser",
        "schemaVersion": 38,
        "version": 1,
        "refresh": "5s",
        "time": {
            "from": "now-6h",
            "to": "now"
        },
        "panels": [
            # 1. Total PnL Stat Card
            {
                "id": 1,
                "title": "Total Option Buying PnL",
                "type": "stat",
                "gridPos": {"x": 0, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"Total PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "color": {
                            "mode": "thresholds"
                        },
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "red", "value": None},
                                {"color": "green", "value": 0}
                            ]
                        },
                        "mappings": []
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {
                        "values": False,
                        "calcs": ["lastNotNull"],
                        "fields": ""
                    },
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 2. Realized PnL Stat Card
            {
                "id": 2,
                "title": "Realized Convexity PnL",
                "type": "stat",
                "gridPos": {"x": 4, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(realized_pnl, 2) AS \"Realized PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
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
                        }
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 3. Unrealized MTM Stat Card
            {
                "id": 3,
                "title": "Unrealized MTM PnL",
                "type": "stat",
                "gridPos": {"x": 8, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(unrealized_pnl, 2) AS \"Unrealized MTM (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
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
                        }
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 4. Dynamic Risk Sizing Lots
            {
                "id": 4,
                "title": "Dynamic Sizing (Active Lots)",
                "type": "stat",
                "gridPos": {"x": 12, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, total_lots AS \"Lots (2-20)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "none",
                        "color": {"mode": "thresholds"},
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "gray", "value": None},
                                {"color": "blue", "value": 2},
                                {"color": "orange", "value": 10},
                                {"color": "purple", "value": 18}
                            ]
                        }
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 5. NIFTY 50 Spot Level
            {
                "id": 5,
                "title": "NIFTY 50 Spot Level",
                "type": "stat",
                "gridPos": {"x": 16, "y": 0, "w": 4, "h": 4},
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
                        "unit": "none",
                        "decimals": 2,
                        "color": {"mode": "fixed", "fixedColor": "yellow"}
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 6. Open Positions / State
            {
                "id": 6,
                "title": "Active Position / Engine",
                "type": "stat",
                "gridPos": {"x": 20, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, active_legs AS \"Active Legs\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "none",
                        "color": {"mode": "thresholds"},
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "gray", "value": None},
                                {"color": "green", "value": 1}
                            ]
                        }
                    },
                    "overrides": []
                },
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                }
            },
            # 7. Setup Mechanics: NIFTY Spot vs Expanding TWAP & Breakout Bands
            {
                "id": 7,
                "title": "Setup Mechanics: NIFTY Spot vs Expanding TWAP & 1.5σ Breakout Bands",
                "description": "Visualizes spot price relative to expanding TWAP and 1.5-sigma volatility breakout bands. Long CE triggers when spot punches above upper band; Long PE triggers when spot breaks below lower band. Strict 5m candle close TWAP cross triggers exit.",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 4, "w": 16, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(spot_price, 2) AS \"NIFTY Spot\", round(spot_twap, 2) AS \"Expanding TWAP (Exit Trigger)\", round(upper_band, 2) AS \"Upper Band (+1.5σ Breakout)\", round(lower_band, 2) AS \"Lower Band (-1.5σ Breakout)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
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
                            "matcher": {"id": "byName", "options": "NIFTY Spot"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "yellow"}},
                                {"id": "custom.lineWidth", "value": 2}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Expanding TWAP (Exit Trigger)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "orange"}},
                                {"id": "custom.lineStyle", "value": {"dash": [6, 4], "fill": "dash"}}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Upper Band (+1.5σ Breakout)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "cyan"}},
                                {"id": "custom.lineWidth", "value": 1}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Lower Band (-1.5σ Breakout)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "purple"}},
                                {"id": "custom.lineWidth", "value": 1}
                            ]
                        }
                    ]
                }
            },
            # 8. Dynamic Risk Sizing Progression
            {
                "id": 8,
                "title": "Dynamic Risk Sizing Progression (2 to 20 Lots)",
                "description": "5-Factor Dynamic Risk Scoring allocates between 2 and 20 lots based on breakout impulse, option direction, entry time, and premium tier.",
                "type": "timeseries",
                "gridPos": {"x": 16, "y": 4, "w": 8, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, total_lots AS \"Lots Sized (2-20)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "custom": {
                            "drawStyle": "bars",
                            "fillOpacity": 80,
                            "gradientMode": "opacity"
                        },
                        "color": {"mode": "fixed", "fixedColor": "purple"}
                    },
                    "overrides": []
                }
            },
            # 9. Real-time PnL Evolution
            {
                "id": 9,
                "title": "Option Buying Cumulative PnL Evolution (Tick-by-Tick)",
                "description": "Real-time tick PnL trajectory for Volatility Option Buying (Long Convexity).",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 12, "w": 14, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"Total PnL (₹)\", round(realized_pnl, 2) AS \"Realized PnL (₹)\", round(unrealized_pnl, 2) AS \"Unrealized MTM (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "smooth",
                            "lineWidth": 2,
                            "fillOpacity": 15,
                            "gradientMode": "opacity"
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Total PnL (₹)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}},
                                {"id": "custom.lineWidth", "value": 3}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Realized PnL (₹)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "blue"}}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Unrealized MTM (₹)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "orange"}}
                            ]
                        }
                    ]
                }
            },
            # 10. Underwater Drawdown
            {
                "id": 10,
                "title": "Drawdown Progression from Peak Equity (₹)",
                "description": "Visualizes high-water mark excursion and intraday drawdown depth for Option Buying.",
                "type": "timeseries",
                "gridPos": {"x": 14, "y": 12, "w": 10, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl - max(total_pnl) OVER (PARTITION BY date ORDER BY timestamp ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS \"Drawdown (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "color": {"mode": "fixed", "fixedColor": "red"},
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "linear",
                            "lineWidth": 1.5,
                            "fillOpacity": 30
                        }
                    },
                    "overrides": []
                }
            },
            # 11. Contract Premium Trajectory
            {
                "id": 11,
                "title": "Contract Premium Trajectory (Rule: Entry ≤ ₹155)",
                "description": "Monitors the candidate contract premium relative to the mandatory ₹155 ceiling.",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 20, "w": 12, "h": 7},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(entry_premium, 2) AS \"Entry Premium (₹)\", round(option_price, 2) AS \"Current Option LTP (₹)\", 155.0 AS \"Max Entry Ceiling (₹155)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) AND (entry_premium > 0) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "linear",
                            "lineWidth": 2
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Max Entry Ceiling (₹155)"},
                            "properties": [
                                {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 4], "fill": "dash"}}
                            ]
                        }
                    ]
                }
            },
            # 12. Gamma Walls & PCR Structure
            {
                "id": 12,
                "title": "Gamma Walls & Put-Call Ratio (PCR)",
                "description": "Open interest anchor levels defining upper resistance (Call Wall) and lower support (Put Wall).",
                "type": "timeseries",
                "gridPos": {"x": 12, "y": 20, "w": 12, "h": 7},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(call_wall, 2) AS \"Call Wall Resistance\", round(put_wall, 2) AS \"Put Wall Support\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "custom": {
                            "drawStyle": "line",
                            "lineInterpolation": "stepAfter",
                            "lineWidth": 1.5
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Call Wall Resistance"},
                            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Put Wall Support"},
                            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}]
                        }
                    ]
                }
            },
            # 13. Trade Execution Log Table
            {
                "id": 13,
                "title": "Option Buying Trade Execution Log & Setup Progress",
                "description": "Real-time audit log of all Option Buying trades with entry/exit premiums, sized lots, signal engines, and execution routing.",
                "type": "table",
                "gridPos": {"x": 0, "y": 27, "w": 24, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS \"Timestamp\", strike AS \"Strike\", option_type AS \"Type\", leg_type AS \"Signal Engine\", lots AS \"Lots\", lots * lot_size AS \"Units\", round(entry_price, 2) AS \"Entry Premium (₹)\", round(exit_price, 2) AS \"Exit Premium (₹)\", round(pnl, 2) AS \"Realized PnL (₹)\", status AS \"Exit Trigger\", broker_status AS \"Broker Status\" FROM default.strategy_trades WHERE model_id = 'OPTION_BUYING' ORDER BY timestamp DESC LIMIT 50",
                        "refId": "A"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "custom": {
                            "align": "auto",
                            "displayMode": "auto"
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Realized PnL (₹)"},
                            "properties": [
                                {"id": "unit", "value": "currencyINR"},
                                {
                                    "id": "color",
                                    "value": {
                                        "mode": "thresholds"
                                    }
                                },
                                {
                                    "id": "thresholds",
                                    "value": {
                                        "mode": "absolute",
                                        "steps": [
                                            {"color": "red", "value": None},
                                            {"color": "green", "value": 0}
                                        ]
                                    }
                                },
                                {"id": "custom.displayMode", "value": "color-background"}
                            ]
                        }
                    ]
                }
            },
            # 14. Barbell Portfolio Context
            {
                "id": 14,
                "title": "Barbell Portfolio Context: Option Buying Convexity vs Strategy 6 Theta",
                "description": "Compares Option Buying convexity spikes against Strategy 6 theta decay to visualize the barbell portfolio synergy.",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 35, "w": 24, "h": 7},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"Option Buying Convexity PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'OPTION_BUYING') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "A"
                    },
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "format": 1,
                        "rawSql": "SELECT timestamp AS time, round(total_pnl, 2) AS \"Strategy 6 Theta PnL (₹)\" FROM default.strategy_tick_pnl WHERE (model_id = 'STRATEGY_6') AND (date = today()) ORDER BY timestamp ASC",
                        "refId": "B"
                    }
                ],
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "custom": {
                            "drawStyle": "line",
                            "lineWidth": 2,
                            "fillOpacity": 10
                        }
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Option Buying Convexity PnL (₹)"},
                            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "purple"}}]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Strategy 6 Theta PnL (₹)"},
                            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}]
                        }
                    ]
                }
            }
        ]
    },
    "overwrite": True
}

resp = requests.post(
    f"{GRAFANA_URL}/api/dashboards/db",
    json=dashboard,
    auth=AUTH,
    headers={"Content-Type": "application/json"}
)

print(f"HTTP Status: {resp.status_code}")
print(resp.json())
