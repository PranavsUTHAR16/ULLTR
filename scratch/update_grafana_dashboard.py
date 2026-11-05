#!/usr/bin/env python3
import json
import requests

DASHBOARD_UID = "model-v8-tick-pnl"
GRAFANA_URL = "http://localhost:3000"
DATASOURCE_UID = "effguuyynorggf"

dashboard_payload = {
    "dashboard": {
        "id": None,
        "uid": DASHBOARD_UID,
        "title": "Model V6.6 - Volatility Selling Engine (Tick by Tick PnL Dashboard)",
        "tags": ["quant", "model_v6_6", "strategy_6", "pnl", "tick", "volatility_selling"],
        "timezone": "browser",
        "editable": True,
        "refresh": "1s",
        "liveNow": True,
        "time": {
            "from": "now-6h",
            "to": "now"
        },
        "panels": [
            {
                "id": 1,
                "title": "Model V6.6 Net Total PnL (₹)",
                "type": "stat",
                "gridPos": {"x": 0, "y": 0, "w": 6, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "decimals": 2,
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "#ef4444", "value": None},
                                {"color": "#10b981", "value": 0}
                            ]
                        }
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, total_pnl AS \"Total Net PnL\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 2,
                "title": "Realized PnL (₹)",
                "type": "stat",
                "gridPos": {"x": 6, "y": 0, "w": 5, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "decimals": 2,
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "#ef4444", "value": None},
                                {"color": "#38bdf8", "value": 0}
                            ]
                        }
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, realized_pnl AS \"Realized PnL\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 3,
                "title": "Unrealized MTM (₹)",
                "type": "stat",
                "gridPos": {"x": 11, "y": 0, "w": 5, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "decimals": 2,
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [
                                {"color": "#ef4444", "value": None},
                                {"color": "#a855f7", "value": 0}
                            ]
                        }
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, unrealized_pnl AS \"Unrealized MTM\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 4,
                "title": "Active Allocation & Delta",
                "type": "stat",
                "gridPos": {"x": 16, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "vertical",
                    "textMode": "auto",
                    "colorMode": "background",
                    "graphMode": "none"
                },
                "fieldConfig": {
                    "defaults": {
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [{"color": "#6366f1", "value": None}]
                        }
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, total_lots AS \"Lots (20)\", active_legs AS \"Open Legs\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 5,
                "title": "Index Spot LTP",
                "type": "stat",
                "gridPos": {"x": 20, "y": 0, "w": 4, "h": 4},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                    "orientation": "auto",
                    "textMode": "auto",
                    "colorMode": "value",
                    "graphMode": "area"
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "decimals": 1,
                        "thresholds": {
                            "mode": "absolute",
                            "steps": [{"color": "#94a3b8", "value": None}]
                        }
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, spot_price AS \"Spot LTP\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 6,
                "title": "Tick-by-Tick Cumulative PnL Curves (Model V6.6 Total, Realized & Unrealized MTM)",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 4, "w": 24, "h": 12},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "min", "max"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "drawStyle": "line",
                        "lineInterpolation": "linear",
                        "lineWidth": 2,
                        "fillOpacity": 10,
                        "gradientMode": "opacity",
                        "spanNulls": True
                    },
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "Model V6.6 Total Net PnL"},
                            "properties": [
                                {"id": "custom.lineWidth", "value": 3},
                                {"id": "color", "value": {"fixedColor": "#10b981", "mode": "fixed"}}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Realized PnL"},
                            "properties": [
                                {"id": "custom.lineWidth", "value": 2},
                                {"id": "color", "value": {"fixedColor": "#38bdf8", "mode": "fixed"}}
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Unrealized MTM"},
                            "properties": [
                                {"id": "custom.lineWidth", "value": 1.5},
                                {"id": "custom.lineStyle", "value": {"dash": [4, 4], "fill": "dash"}},
                                {"id": "color", "value": {"fixedColor": "#a855f7", "mode": "fixed"}}
                            ]
                        }
                    ]
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, total_pnl AS \"Model V6.6 Total Net PnL\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    },
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, realized_pnl AS \"Realized PnL\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "B"
                    },
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, unrealized_pnl AS \"Unrealized MTM\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "C"
                    }
                ]
            },
            {
                "id": 7,
                "title": "Intraday Peak-to-Trough Running Drawdown Profile (₹)",
                "type": "timeseries",
                "gridPos": {"x": 0, "y": 16, "w": 24, "h": 6},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "options": {
                    "legend": {"displayMode": "list", "placement": "bottom", "calcs": ["min", "lastNotNull"]},
                    "tooltip": {"mode": "single", "sort": "none"}
                },
                "fieldConfig": {
                    "defaults": {
                        "unit": "currencyINR",
                        "drawStyle": "line",
                        "lineInterpolation": "linear",
                        "lineWidth": 1.5,
                        "fillOpacity": 30,
                        "color": {"fixedColor": "#ef4444", "mode": "fixed"}
                    }
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 1,
                        "rawSql": (
                            "SELECT timestamp AS time, round(total_pnl - max(total_pnl) OVER ("
                            "PARTITION BY date ORDER BY timestamp ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS \"Drawdown (₹)\" "
                            "FROM default.strategy_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp ASC;"
                        ),
                        "refId": "A"
                    }
                ]
            },
            {
                "id": 8,
                "title": "MODEL V6.6 OPTION LEGS REAL-TIME MONITOR & MTM EXECUTION",
                "type": "row",
                "gridPos": {"x": 0, "y": 22, "w": 24, "h": 1},
                "collapsed": False
            },
            {
                "id": 9,
                "title": "Active Option Legs Monitor & Live MTM (Strike / LTP / Leg PnL)",
                "type": "table",
                "gridPos": {"x": 0, "y": 23, "w": 24, "h": 8},
                "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                "fieldConfig": {
                    "defaults": {"align": "auto"},
                    "overrides": [
                        {
                            "matcher": {"id": "byName", "options": "PnL (₹)"},
                            "properties": [
                                {"id": "unit", "value": "currencyINR"},
                                {"id": "decimals", "value": 2},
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
                                            {"color": "#ef4444", "value": None},
                                            {"color": "#10b981", "value": 0}
                                        ]
                                    }
                                }
                            ]
                        },
                        {
                            "matcher": {"id": "byName", "options": "Entry ₹"},
                            "properties": [{"id": "unit", "value": "currencyINR"}, {"id": "decimals", "value": 2}]
                        },
                        {
                            "matcher": {"id": "byName", "options": "LTP ₹"},
                            "properties": [{"id": "unit", "value": "currencyINR"}, {"id": "decimals", "value": 2}]
                        },
                        {
                            "matcher": {"id": "byName", "options": "SL ₹"},
                            "properties": [{"id": "unit", "value": "currencyINR"}, {"id": "decimals", "value": 2}]
                        }
                    ]
                },
                "targets": [
                    {
                        "datasource": {"type": "grafana-clickhouse-datasource", "uid": DATASOURCE_UID},
                        "editorType": "sql",
                        "format": 0,
                        "rawSql": (
                            "SELECT "
                            "formatDateTime(timestamp, '%H:%M:%S') AS \"Time\", "
                            "leg_name AS \"Leg\", "
                            "direction AS \"Side\", "
                            "strike AS \"Strike\", "
                            "option_type AS \"Type\", "
                            "lots AS \"Lots\", "
                            "entry_price AS \"Entry ₹\", "
                            "current_price AS \"LTP ₹\", "
                            "sl_price AS \"SL ₹\", "
                            "round(pnl, 2) AS \"PnL (₹)\", "
                            "status AS \"Status\" "
                            "FROM default.strategy_leg_tick_pnl "
                            "WHERE model_id = 'STRATEGY_6' AND date = today() "
                            "ORDER BY timestamp DESC "
                            "LIMIT 50;"
                        ),
                        "refId": "A"
                    }
                ]
            }
        ]
    },
    "overwrite": True
}

def update_dashboard():
    url = f"{GRAFANA_URL}/api/dashboards/db"
    headers = {"Content-Type": "application/json"}
    auth = ("admin", "admin")

    print(f"Deploying updated Model V6.6 Dashboard to Grafana: {url}...")
    response = requests.post(url, headers=headers, auth=auth, data=json.dumps(dashboard_payload))

    if response.status_code == 200:
        res_data = response.json()
        print(" Successfully updated Grafana Dashboard!")
        print(f" Dashboard URL: {GRAFANA_URL}{res_data.get('url')}")
    else:
        print(f" Failed to update dashboard. Status: {response.status_code}")
        print(response.text)

if __name__ == "__main__":
    update_dashboard()
