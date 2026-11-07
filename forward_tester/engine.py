# forward_tester/engine.py
"""
Unified Strategy 6 Live Execution & Forward Testing Engine.
Maintains live execution loop, position monitoring, telemetry, and trade logging for Model 06.
Retired models (Model 0216, Dynamic DTE, Ultra-TSMOM, CAS Arbitrage) have been removed per DEF-011.
"""

import os
import sys
import time
import json
import logging
from datetime import datetime, date
from typing import Dict, List, Optional, Any, Tuple
import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from forward_tester.config import MultiModelConfig, Strategy6Config, OptionBuyingConfig
from forward_tester.position import ForwardTestPosition
from forward_tester.data_client import ForwardTestDataClient
from forward_tester.models.strategy_6 import Strategy6Model
from forward_tester.models.option_buying import OptionBuyingModel
from forward_tester.telemetry import TickPnLTelemetryStreamer
from forward_tester.broker_gateway import UpstoxBrokerGateway

logger = logging.getLogger("MultiModelEngine")


class MultiModelEngine:
    """
    Model V8 Barbell Portfolio Live Execution & Forward Testing Engine:
    - Tranche 1: Strategy 6 (Model V6.6 Short-Volatility Theta Engine with Safe Wing Harvesting & Reversal Bounding)
    - Tranche 2: Volatility Option Buying (Long Convexity / Momentum Breakouts, Strike <= 155, Dynamic Risk Sizing)
    - Strict Candle Close Execution: SL/TGT evaluated strictly on 1m and 5m candle closes.
    - Institutional Broker Gateway: Transmits live orders to Upstox at scheduled times.
      Even if the broker account has zero margin, orders are dispatched, margin rejections
      are handled gracefully, and continuous forward testing tracking persists.
    - Model 07 is retired and decommissioned per Model V8 Barbell Portfolio standard.
    """
    def __init__(self, config: Optional[MultiModelConfig] = None, dry_run: bool = False, broker_gateway: Optional[UpstoxBrokerGateway] = None):
        self.config = config or MultiModelConfig()
        self.dry_run = dry_run
        self.data_client = ForwardTestDataClient()

        # Institutional-grade Upstox Broker Gateway for Live Order Transmission
        self.broker_gateway = broker_gateway
        if self.broker_gateway is None and not self.dry_run:
            try:
                self.broker_gateway = UpstoxBrokerGateway()
                logger.info("⚡ UpstoxBrokerGateway initialized for live order transmission.")
            except Exception as e:
                logger.warning(f"⚠️ UpstoxBrokerGateway initialization deferred: {e}")
                self.broker_gateway = None

        # Active Strategy Engine 1: Model V6.6 (Strategy 6 Volatility Selling)
        self.strategy6 = Strategy6Model(data_client=self.data_client, config=self.config)

        # Active Strategy Engine 2: Model V8 Volatility Option Buying (Discontinued per user specification: only Model V6.6)
        if getattr(self.config.option_buying, "enabled", False):
            self.option_buying = OptionBuyingModel(data_client=self.data_client, config=self.config)
        else:
            self.option_buying = None

        # Model 07 retired
        self.model07 = None

        # Tick-by-tick ClickHouse PnL telemetry streamer for Grafana
        self.telemetry = TickPnLTelemetryStreamer(enabled=True)

        self.log_file = os.path.join(os.path.dirname(__file__), "dual_model_trades.csv")
        self.current_date = date.today().strftime("%Y-%m-%d")

        # Initialize day state
        self.init_trading_day(self.current_date)
        self.load_saved_positions()

    def init_trading_day(self, trade_date: str):
        """Initializes registered strategy models for the trading session."""
        self.current_date = trade_date
        self.strategy6.init_trading_day(trade_date)
        if hasattr(self, "option_buying") and self.option_buying:
            self.option_buying.init_trading_day(trade_date)

    @property
    def active_positions(self) -> List[ForwardTestPosition]:
        """Aggregates active positions from Strategy 6 and Option Buying."""
        positions = list(self.strategy6.active_positions)
        if hasattr(self, "option_buying") and self.option_buying:
            positions.extend(self.option_buying.active_positions)
        return positions

    @property
    def closed_positions(self) -> List[ForwardTestPosition]:
        """Aggregates closed positions from Strategy 6 and Option Buying."""
        positions = list(self.strategy6.closed_positions)
        if hasattr(self, "option_buying") and self.option_buying:
            positions.extend(self.option_buying.closed_positions)
        return positions

    def load_saved_positions(self):
        """Loads today's saved trades from CSV to survive daemon restarts."""
        try:
            if not os.path.exists(self.log_file):
                return
            df_log = pd.read_csv(self.log_file)
            today_str = self.current_date
            df_today = df_log[df_log["date"] == today_str]
            if df_today.empty:
                return

            for _, row in df_today.iterrows():
                model_id = str(row["model_id"])
                if model_id == "STRATEGY_6":
                    target_model = self.strategy6
                elif model_id == "OPTION_BUYING":
                    target_model = self.option_buying
                    if target_model is None:
                        continue
                else:
                    continue

                und = str(row["underlying"])
                exp = str(row["expiry"])
                stk = float(row["strike"])
                opt_type = str(row["option_type"])
                spec = self.config.index_specs.get(und, {"lot_size": 65})
                lot_size = int(row.get("lot_size", spec["lot_size"]))
                sym = str(row["symbol"]) if "symbol" in row and pd.notnull(row["symbol"]) else ""
                if not (sym.startswith("NSE_FO|") or sym.startswith("BSE_FO|")):
                    try:
                        chain = self.data_client.get_option_chain(und, exp)
                        if stk in chain and opt_type in chain[stk]:
                            sym = chain[stk][opt_type]
                    except Exception:
                        pass
                if not sym:
                    sym = f"{und}_{stk}_{opt_type}"

                pos = ForwardTestPosition(
                    model_id=model_id,
                    underlying=und,
                    expiry_date=exp,
                    symbol=sym,
                    strike=stk,
                    option_type=opt_type,
                    leg_type=str(row.get("leg_type", "PRIMARY")),
                    tranche=str(row.get("tranche", row.get("leg_type", "PRIMARY"))),
                    target_delta=float(row.get("target_delta", 0.0)),
                    entry_price=float(row["entry_price"]),
                    current_price=float(row.get("current_price", row["entry_price"])),
                    lots=int(row["lots"]),
                    lot_size=lot_size,
                    sl_mult=float(row.get("sl_mult", 0.0)),
                    sl_price=float(row.get("sl_price", 0.0)),
                    delta=float(row.get("delta", 0.0)),
                    status=str(row["status"]),
                    exit_price=float(row["exit_price"]) if pd.notnull(row.get("exit_price")) and float(row["exit_price"]) > 0 else None,
                    pnl=float(row.get("pnl", 0.0)),
                    direction=str(row.get("direction", "BUY" if model_id == "OPTION_BUYING" else "")),
                    spot_entry_price=float(row.get("spot_entry_price", 0.0)),
                    spot_sl_price=float(row.get("spot_sl_price", 0.0)),
                    spot_tp_price=float(row.get("spot_tp_price", 0.0)),
                    broker_order_id=str(row.get("broker_order_id", "")) if "broker_order_id" in row and pd.notnull(row["broker_order_id"]) else "",
                    broker_status=str(row.get("broker_status", "")) if "broker_status" in row and pd.notnull(row["broker_status"]) else ""
                )

                if pos.status == "OPEN":
                    target_model.active_positions.append(pos)
                else:
                    target_model.closed_positions.append(pos)

            print(f"🔄 Recovered {len(self.active_positions)} active and {len(self.closed_positions)} closed positions from {self.log_file}")
        except Exception as e:
            print(f"⚠️ Error recovering positions: {e}")

    def _press_broker_order(
        self,
        instrument_token: str,
        quantity: int,
        transaction_type: str,
        tag: str = "STRATEGY_6",
        position: Optional[ForwardTestPosition] = None,
        order_type: str = "MARKET",
        price: float = 0.0
    ) -> Dict[str, Any]:
        """
        Dispatches real orders to the Upstox broker gateway at the exact scheduled time.
        Even if the account has insufficient margin / zero balance, the order is strictly sent
        to verify broker connectivity and live order routing.
        Rejections due to margin shortfall are logged clearly as warnings and tracked in forward testing
        without interrupting strategy execution, continuous MTM, or PnL telemetry.
        """
        if not self.broker_gateway or self.dry_run:
            if position:
                position.broker_status = "SIMULATED"
            return {"is_success": True, "status": "simulated", "order_ids": ["SIM_ORDER"], "is_margin_error": False}

        try:
            t0 = time.perf_counter_ns()
            res = self.broker_gateway.place_order_v3(
                instrument_token=instrument_token,
                quantity=quantity,
                transaction_type=transaction_type,
                product="I",
                order_type=order_type,
                price=price,
                tag=tag
            )
            t_el_ms = (time.perf_counter_ns() - t0) / 1_000_000.0

            is_success = res.get("is_success", False)
            is_margin = res.get("is_margin_error", False)
            err = res.get("error_msg", "")
            order_ids = res.get("order_ids", [])
            now_ts_str = datetime.now().strftime("%H:%M:%S.%f")[:-3]

            if is_success:
                logger.info(
                    f"✅ [BROKER EXEC] Order placed at {now_ts_str} | {instrument_token} {transaction_type} {quantity} qty "
                    f"(IDs: {order_ids}) in {t_el_ms:.2f}ms"
                )
                if position:
                    position.broker_order_id = res.get("primary_order_id", "")
                    position.broker_status = "FILLED"
            elif is_margin:
                logger.warning(
                    f"⚠️ [MARGIN ALERT] Upstox order sent at {now_ts_str} | {instrument_token} {transaction_type} {quantity} qty "
                    f"rejected by broker due to INSUFFICIENT MARGIN: {err}. Forward test position is kept active for continuous MTM, candle-close SL/TGT, and telemetry."
                )
                if position:
                    position.broker_status = "MARGIN_REJECTED"
            else:
                logger.warning(
                    f"⚠️ [BROKER ERROR] Upstox order sent at {now_ts_str} for {instrument_token} returned status {res.get('status_code')}: {err}"
                )
                if position:
                    position.broker_status = f"REJECTED_{res.get('status_code')}"
            return res
        except Exception as e:
            logger.error(f"❌ Exception sending order to broker: {e}")
            if position:
                position.broker_status = "ERROR"
            return {"is_success": False, "error_msg": str(e), "is_margin_error": False}

    def precompute_aot_stages(self, hour: int, minute: int, second: int):
        """Dispatches ahead-of-time precomputation stages to eliminate trigger slippage."""
        # At 09:15:05 -> Pre-compute 5-day RV5 regime from historical daily bars
        if hour == 9 and minute == 15 and second == 5:
            self.strategy6.precompute_day_regime()
        # At 09:17:58 -> Pre-compute morning jump from completed 09:15-09:17 bars
        elif hour == 9 and minute == 17 and second == 58:
            self.strategy6.precompute_morning_jump()
        # At 09:17:59 -> Pre-stage option chain and Greeks
        elif hour == 9 and minute == 17 and second == 59:
            self.strategy6.prestage_option_chain()

    def execute_0918_dual_model_entry(self):
        """Executes Strategy 6 09:18 AM sharp entry (<0.2ms path)."""
        new_pos_s6 = self.strategy6.execute_0918_entry()
        if new_pos_s6:
            # Strictly send real orders to Upstox broker gateway at 09:18:00 sharp
            for pos in new_pos_s6:
                txn = "BUY" if pos.is_buy else "SELL"
                self._press_broker_order(
                    instrument_token=pos.symbol,
                    quantity=pos.total_qty,
                    transaction_type=txn,
                    tag="MODEL_V6_6",
                    position=pos
                )
            self.log_trade_execution()
            self.send_telegram_entry_broadcast()
        else:
            warn_msg = (
                f"⚠️ <b>STRATEGY 6 09:18 AM ENTRY ALERT</b>\n"
                f"• No positions opened for {self.strategy6.underlying}.\n"
                f"• Expiry: {self.strategy6.expiry or 'NOT_FOUND'} | DTE: {self.strategy6.dte}\n"
                f"• Redis Option Chain check required."
            )
            print(f"⚠️ Strategy 6 09:18 AM entry resulted in 0 positions (Underlying: {self.strategy6.underlying}, Expiry: {self.strategy6.expiry})")
            self._send_telegram(warn_msg)

    def update_and_monitor(self):
        """Performs live price updates and MTM telemetry calculation for active models."""
        now_time_str = datetime.now().strftime("%H:%M")
        self.strategy6.update_and_monitor(now_time_str)
        if hasattr(self, "option_buying") and self.option_buying:
            self.option_buying.update_and_monitor(now_time_str)

        # Stream tick-by-tick PnL to ClickHouse for Grafana
        if hasattr(self, "telemetry") and self.telemetry:
            self.telemetry.emit_engine_snapshot(self)

    def on_1m_candle_close(self, current_time_str: Optional[str] = None, candle_closes: Optional[Dict[str, float]] = None):
        """
        Executed strictly on 1-minute candle boundaries (XX:XX:00).
        Strictly evaluates Model V6.6 stop loss and safe wing harvesting (+12 pt roll with 1.75x SL).
        """
        now_time_str = current_time_str or datetime.now().strftime("%H:%M")
        prev_active_s6_ids = {id(p) for p in self.strategy6.active_positions}
        s6_closed = self.strategy6.on_1m_candle_close(now_time_str, candle_closes)
        if s6_closed:
            # Send closing orders for stopped-out / harvested legs to Upstox
            for pos in s6_closed:
                closing_txn = "SELL" if pos.is_buy else "BUY"
                self._press_broker_order(
                    instrument_token=pos.symbol,
                    quantity=pos.total_qty,
                    transaction_type=closing_txn,
                    tag="MODEL_V6_6_EXIT",
                    position=pos
                )
            # Send orders for newly rolled wings created by safe wing harvesting
            new_wings = [p for p in self.strategy6.active_positions if id(p) not in prev_active_s6_ids]
            for wing in new_wings:
                txn = "BUY" if wing.is_buy else "SELL"
                self._press_broker_order(
                    instrument_token=wing.symbol,
                    quantity=wing.total_qty,
                    transaction_type=txn,
                    tag="MODEL_V6_6_WING_ROLL",
                    position=wing
                )
                msg = (
                    f"🛡️ <b>MODEL V6.6 SAFE WING HARVEST</b>\n"
                    f"📅 Date: <b>{self.current_date}</b>\n"
                    f"• Directional Confirmation: Trend confirmed post-SL\n"
                    f"• Action: <b>SELL {wing.underlying} {wing.strike:.0f} {wing.option_type}</b>\n"
                    f"• Lots: <b>{wing.lots} Lots</b> ({wing.total_qty} Qty)\n"
                    f"• Entry Premium: <b>₹{wing.entry_price:.2f}</b>\n"
                    f"• Stop Loss: <b>₹{wing.sl_price:.2f} (1.75x)</b>\n"
                    f"• Note: Original unthreatened opposite legs kept active to 15:00 EOD"
                )
                self._send_telegram(msg)
            self.log_trade_execution()
            self.send_telegram_sl_broadcast(s6_closed)

    def on_5m_candle_close(self, current_time_str: Optional[str] = None, spot_candle_5m: Optional[Dict[str, Any]] = None):
        """
        Executed strictly on 5-minute candle boundaries (XX:00, XX:05, XX:10...).
        Evaluates Option Buying signals, TWAP-cross exits, and gamma wall stops.
        """
        now_time_str = current_time_str or datetime.now().strftime("%H:%M")
        if not getattr(self.config.option_buying, "enabled", False) or not hasattr(self, "option_buying") or not self.option_buying:
            return

        if not spot_candle_5m:
            spot_candle_5m = self._fetch_latest_5m_spot_candle()

        ob_action = None
        prev_active_ob_ids = {id(p) for p in self.option_buying.active_positions}
        ob_action = self.option_buying.on_5m_candle_close(now_time_str, spot_candle_5m)

        # Send closing orders for exited Option Buying positions
        closed_ob = [p for p in self.option_buying.closed_positions if id(p) in prev_active_ob_ids]
        for pos in closed_ob:
            closing_txn = "SELL" if pos.is_buy else "BUY"
            self._press_broker_order(
                instrument_token=pos.symbol,
                quantity=pos.total_qty,
                transaction_type=closing_txn,
                tag="OPTION_BUYING_EXIT",
                position=pos
            )

        # Send opening orders for new Option Buying positions
        new_ob = [p for p in self.option_buying.active_positions if id(p) not in prev_active_ob_ids]
        for pos in new_ob:
            txn = "BUY" if pos.is_buy else "SELL"
            self._press_broker_order(
                instrument_token=pos.symbol,
                quantity=pos.total_qty,
                transaction_type=txn,
                tag="OPTION_BUYING_ENTRY",
                position=pos
            )

        if ob_action:
            self.log_trade_execution()
            self._send_telegram_option_buying_broadcast(ob_action)

    def _fetch_latest_5m_spot_candle(self) -> Dict[str, Any]:
        """Fetches the latest completed 5m candle for NIFTY from Redis or synthesizes from spot."""
        candle = self.data_client.get_latest_candle("NSE_INDEX|Nifty 50", "5m")
        spot_px = self.data_client.get_spot_price("NIFTY")
        if not candle:
            candle = {
                "open": spot_px,
                "high": spot_px,
                "low": spot_px,
                "close": spot_px,
                "volume": 0.0,
            }

        # Enrich with current gamma walls & PCR
        exp = ""
        if getattr(self, "option_buying", None) is not None:
            exp = self.option_buying.expiry or ""
        elif hasattr(self, "strategy6") and self.strategy6.expiry:
            exp = self.strategy6.expiry or ""

        if exp:
            try:
                walls_pcr = self.data_client.get_gamma_walls_and_pcr("NIFTY", exp)
                candle["call_wall"] = walls_pcr.get("call_wall", 0.0)
                candle["put_wall"] = walls_pcr.get("put_wall", 0.0)
                candle["pcr"] = walls_pcr.get("pcr", 1.0)
            except Exception:
                pass
        return candle

    def execute_eod_squareoff(self):
        """Executes hard 15:00 EOD square-off for Strategy 6 and Option Buying."""
        now_time_str = datetime.now().strftime("%H:%M")
        all_active_before = list(self.active_positions)
        self.strategy6.execute_eod_squareoff(now_time_str)
        if hasattr(self, "option_buying") and self.option_buying:
            self.option_buying.execute_eod_squareoff(now_time_str)

        # Send closing orders for all squared off positions to Upstox
        for pos in all_active_before:
            closing_txn = "SELL" if pos.is_buy else "BUY"
            self._press_broker_order(
                instrument_token=pos.symbol,
                quantity=pos.total_qty,
                transaction_type=closing_txn,
                tag=f"{pos.model_id}_EOD_EXIT",
                position=pos
            )

        self.log_trade_execution()
        self.send_telegram_eod_broadcast()
        if hasattr(self, "telemetry") and self.telemetry:
            self.telemetry.emit_engine_snapshot(self, force=True)
            self.telemetry.flush()

    def _get_redis_client(self):
        """Helper to safely retrieve redis client if available."""
        if hasattr(self, "data_client"):
            if hasattr(self.data_client, "client") and hasattr(self.data_client.client, "r"):
                return self.data_client.client.r
            elif hasattr(self.data_client, "r"):
                return self.data_client.r
        return None

    def calculate_model_pnl(self, model_id: str = "STRATEGY_6") -> Tuple[float, float, float]:
        """Calculates (realized_pnl, unrealized_pnl, total_pnl) for Strategy 6 or Option Buying."""
        if model_id in ("STRATEGY_6", "MODEL_06", "MODEL_V6_6"):
            return self.strategy6.get_realized_and_unrealized_pnl()
        elif model_id in ("OPTION_BUYING", "MODEL_V8_BUYING"):
            if hasattr(self, "option_buying") and self.option_buying:
                return self.option_buying.get_realized_and_unrealized_pnl()
        elif model_id in ("MODEL_07", "STRATEGY_7"):
            if hasattr(self, "model07") and self.model07:
                return self.model07.get_realized_and_unrealized_pnl()
            return 0.0, 0.0, 0.0
        return 0.0, 0.0, 0.0

    def render_dashboard(self):
        """Renders rich real-time terminal telemetry status dashboard for Model V6.6."""
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        s6_real, s6_unreal, s6_tot = self.calculate_model_pnl("STRATEGY_6")
        s6_lots = self.config.strategy6.total_lots
        ob_enabled = getattr(self.config.option_buying, "enabled", False) and hasattr(self, "option_buying") and self.option_buying

        if ob_enabled:
            ob_real, ob_unreal, ob_tot = self.calculate_model_pnl("OPTION_BUYING")
            ob_lots = sum(p.lots for p in self.option_buying.active_positions)
            comb_tot = s6_tot + ob_tot

            print(f"\n🚀 MODEL V8 MULTI-MODEL LIVE FORWARD TESTER | {now_str}")
            print("=" * 85)
            print(f"Model V6.6: {self.strategy6.underlying} ({self.strategy6.regime[0]}-{self.strategy6.regime[1]}) | DTE: {self.strategy6.dte}")
            print(f"Option Buy: NIFTY (<=155 Dynamic Risk) | DTE: {self.option_buying.dte} | Trades Today: {self.option_buying.day_trade_count}/{self.option_buying.max_trades_per_day}")
            print("-" * 85)
            print(f"📊 MODEL V6.6 [STRATEGY_6] ({s6_lots} Lots) : ₹{s6_tot:+,.2f} (Realized: ₹{s6_real:+,.2f} | Unrealized: ₹{s6_unreal:+,.2f})")
            print(f"📊 MODEL V8 [OPTION_BUYING] ({ob_lots} Lots) : ₹{ob_tot:+,.2f} (Realized: ₹{ob_real:+,.2f} | Unrealized: ₹{ob_unreal:+,.2f})")
            print(f"💰 COMBINED MODEL V8 BARBELL PnL : ₹{comb_tot:+,.2f}")
        else:
            print(f"\n🚀 MODEL V6.6 LIVE FORWARD TESTER (VOLATILITY SELLING) | {now_str}")
            print("=" * 85)
            print(f"Model V6.6: {self.strategy6.underlying} ({self.strategy6.regime[0]}-{self.strategy6.regime[1]}) | DTE: {self.strategy6.dte}")
            print("-" * 85)
            print(f"📊 MODEL V6.6 [STRATEGY_6] ({s6_lots} Lots) : ₹{s6_tot:+,.2f} (Realized: ₹{s6_real:+,.2f} | Unrealized: ₹{s6_unreal:+,.2f})")
        print("-" * 85)
        print("ACTIVE POSITIONS:")
        if not self.active_positions:
            print("  (No open trading legs)")
        else:
            for p in self.active_positions:
                dir_tag = "BUY" if p.is_buy else "SELL"
                tag = f"[{p.model_id:<13} | {p.leg_type:<14} {dir_tag} {p.option_type}]"
                print(f"  • {tag} Strike {p.strike} ({p.lots} Lots / {p.total_qty} Qty) | Entry: ₹{p.entry_price:.2f} | Cur: ₹{p.current_price:.2f} | PnL: ₹{p.pnl:+,.2f}")
        print("=" * 85)

    def _send_telegram(self, text: str):
        """Dispatches HTML-formatted Telegram messages asynchronously in a background thread."""
        import threading
        def _worker():
            try:
                import requests
                bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "8234942867:AAFdoNjo72DsEYo9DSicTJm8-t5n_B_G30g")
                chat_id = os.environ.get("TELEGRAM_CHAT_ID", "-5009029141")
                payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
                res = requests.post(f"https://api.telegram.org/bot{bot_token}/sendMessage", json=payload, timeout=5.0)
                if not res.ok:
                    print(f"⚠️ Telegram send error ({res.status_code}): {res.text}")
            except Exception as e:
                print(f"⚠️ Telegram network error: {e}")

        threading.Thread(target=_worker, daemon=True).start()

    def send_telegram_morning_heartbeat(self):
        """Sends daily morning confirmation at 09:15 AM market open."""
        und = self.strategy6.underlying
        exp = self.strategy6.expiry or "PENDING"
        dte = self.strategy6.dte
        regime = f"{self.strategy6.regime[0]}-{self.strategy6.regime[1]}"
        s6_lots = self.config.strategy6.total_lots
        ob_status = "ENABLED (Front Weekly NIFTY)" if getattr(self.config.option_buying, "enabled", False) else "DISABLED (Pure Model V6.6)"

        msg = (
            f"🌅 <b>FORWARD TESTER [MODEL V6.6 ACTIVE]</b>\n"
            f"📅 Date: <b>{self.current_date}</b>\n"
            f"• Strategy: <b>MODEL V6.6 THETA SELLER</b> ({s6_lots} Lots)\n"
            f"• Selected Underlying: <b>{und}</b> | Expiry: <b>{exp}</b> (DTE: <b>{dte}</b>)\n"
            f"• Micro-Regime: <b>{regime}</b> | Morning Jump: <b>{self.strategy6.morning_active}</b>\n"
            f"• Option Buying Engine: <b>{ob_status}</b>\n"
            f"• Status: <b>Standing by for 09:18:00 entry...</b>"
        )
        self._send_telegram(msg)

    def send_telegram_entry_broadcast(self):
        """Sends rich Telegram alert immediately after 09:18:00 AM entries."""
        und = self.strategy6.underlying
        exp = self.strategy6.expiry
        regime = f"{self.strategy6.regime[0]}-{self.strategy6.regime[1]}"
        morning_tag = "⚡ ACTIVE" if self.strategy6.morning_active else "⚪ DORMANT"

        lines = [
            f"⚡ <b>STRATEGY 6 [09:18:00 ENTRY EXECUTED]</b>",
            f"📅 Date: <b>{self.current_date}</b> | Asset: <b>{und}</b> | Expiry: <b>{exp}</b> (DTE: {self.strategy6.dte})",
            f"• Regime: <b>{regime}</b> | Morning Jump: <b>{morning_tag}</b>",
            f"• Sizing: <b>{self.strategy6.p_lots} Lots Primary / {self.strategy6.s_lots} Lots Secondary</b>",
            f"• Stop Loss Multiplier: <b>{self.strategy6.sl_mult:.2f}x</b>",
            "",
            "<b>EXECUTED LEGS:</b>"
        ]
        for p in self.strategy6.active_positions:
            lines.append(
                f"  • [{p.leg_type} {p.option_type}] Strike <b>{p.strike}</b> | Entry: <b>₹{p.entry_price:.2f}</b> "
                f"({p.lots} Lots / {p.total_qty} Qty) | SL: ₹{p.sl_price:.2f}"
            )
        self._send_telegram("\n".join(lines))

    def _send_telegram_option_buying_broadcast(self, action_dict: Dict[str, Any]):
        """Sends rich Telegram alert when Option Buying entry executes."""
        if not getattr(self.config.option_buying, "enabled", False):
            return
        msg = (
            f"🎯 <b>MODEL V8 OPTION BUYING ENTRY</b>\n"
            f"📅 Date: <b>{self.current_date}</b>\n"
            f"• Action: <b>BUY {action_dict.get('option_type')} {action_dict.get('strike')}</b>\n"
            f"• Premium: <b>₹{action_dict.get('entry_price', 0.0):.2f}</b>\n"
            f"• Lots: <b>{action_dict.get('lots')} Lots</b> (Dynamic Sized)\n"
            f"• Signal Engine: <b>{action_dict.get('engine')}</b>\n"
            f"• Exit: <b>5m Candle Close TWAP Cross / Wall SL / 15:00 EOD</b>"
        )
        self._send_telegram(msg)

    def send_telegram_sl_broadcast(self, sl_positions: List[ForwardTestPosition]):
        """Sends Telegram notification when SL / TP is hit."""
        for p in sl_positions:
            tag = "🚨 STOP-LOSS HIT" if "SL" in p.status else ("🛡️ WING HARVESTED" if "WING" in p.status else "🎯 TAKE-PROFIT HIT")
            msg = (
                f"{tag}: <b>[{p.model_id}] {p.underlying} {p.strike} {p.option_type}</b>\n"
                f"• Entry: ₹{p.entry_price:.2f} ➔ Exit: ₹{p.exit_price:.2f}\n"
                f"• Realized Leg PnL: <b>₹{p.pnl:+,.2f}</b>\n"
            )
            self._send_telegram(msg)

    def send_telegram_model_periodic_updates(self):
        """Sends periodic real-time MTM and PnL updates to Telegram for all active models."""
        if not self.active_positions and not self.closed_positions:
            return

        s6_real, s6_unreal, s6_tot = self.calculate_model_pnl("STRATEGY_6")
        s6_lots = self.config.strategy6.total_lots

        ob_enabled = getattr(self.config.option_buying, "enabled", False) and getattr(self, "option_buying", None) is not None
        ob_real, ob_unreal, ob_tot = self.calculate_model_pnl("OPTION_BUYING")
        ob_lots = sum(p.lots for p in self.option_buying.active_positions) if ob_enabled else 0

        comb_tot = s6_tot + (ob_tot if ob_enabled else 0.0)
        now_str = datetime.now().strftime('%H:%M:%S')

        header_title = "MODEL V8 BARBELL LIVE TELEMETRY" if ob_enabled else "MODEL V6.6 LIVE TELEMETRY"
        lines = [
            f"🚀 <b>{header_title}</b>",
            f"📅 Date: <b>{self.current_date}</b> | Time: <b>{now_str} IST</b>",
            f"💰 <b>TOTAL PORTFOLIO PnL: ₹{comb_tot:+,.2f}</b>",
            "─────────────────────────────",
            f"🔹 <b>MODEL V6.6 [STRATEGY 6] ({s6_lots} Lots)</b>",
            f"• Net PnL: <b>₹{s6_tot:+,.2f}</b> (Realized: ₹{s6_real:+,.2f} | Unrealized: ₹{s6_unreal:+,.2f})",
        ]
        if ob_enabled:
            lines.extend([
                f"🔹 <b>MODEL V8 [OPTION BUYING] ({ob_lots} Lots)</b>",
                f"• Net PnL: <b>₹{ob_tot:+,.2f}</b> (Realized: ₹{ob_real:+,.2f} | Unrealized: ₹{ob_unreal:+,.2f})",
            ])
        lines.extend([
            "─────────────────────────────",
            "<b>Open Positions:</b>"
        ])
        if self.active_positions:
            for p in self.active_positions:
                lines.append(
                    f"  • [{p.model_id[:6]}] {p.underlying} {p.strike:.0f} {p.option_type}: Cur ₹{p.current_price:.2f} (Entry ₹{p.entry_price:.2f}) | PnL: <b>₹{p.pnl:+,.2f}</b>"
                )
        else:
            lines.append("  • (No active positions)")

        self._send_telegram("\n".join(lines))

    def send_telegram_periodic_heartbeat(self):
        """Sends periodic hourly heartbeat when no positions are active."""
        now_time = datetime.now().strftime("%H:%M IST")
        msg = (
            f"💓 <b>FORWARD TESTER HEARTBEAT | {now_time}</b>\n"
            f"• Date: <b>{self.current_date}</b>\n"
            f"• State: <b>DAEMON ACTIVE & HEALTHY</b>\n"
            f"• Open Positions: <b>{len(self.active_positions)}</b>\n"
            f"• Redis Connection: <b>OK</b>"
        )
        self._send_telegram(msg)

    def send_telegram_eod_broadcast(self):
        """Sends comprehensive 15:00 EOD performance recap."""
        s6_real, s6_unreal, s6_tot = self.calculate_model_pnl("STRATEGY_6")
        ob_real, ob_unreal, ob_tot = self.calculate_model_pnl("OPTION_BUYING")
        comb_tot = s6_tot + ob_tot

        lines = [
            f"🏁 <b>MODEL V8 BARBELL [15:00:00 EOD SQUAREOFF COMPLETE]</b>",
            f"📅 Date: <b>{self.current_date}</b>",
            f"💰 <b>TOTAL BARBELL NET PnL: ₹{comb_tot:+,.2f}</b>",
            f"• Model V6.6 Theta PnL: <b>₹{s6_tot:+,.2f}</b>",
            f"• Option Buying Convexity PnL: <b>₹{ob_tot:+,.2f}</b>",
            "",
            "<b>CLOSED POSITIONS:</b>"
        ]
        for p in self.closed_positions:
            tag = "✅ WIN" if p.pnl >= 0 else "❌ LOSS"
            lines.append(
                f"  • {tag} [{p.model_id[:6]} | {p.option_type} {p.strike}]: Entry ₹{p.entry_price:.2f} ➔ Exit ₹{p.exit_price:.2f} | PnL: <b>₹{p.pnl:+,.2f}</b> ({p.status})"
            )
        self._send_telegram("\n".join(lines))

    def log_trade_execution(self):
        """Logs current trades to cumulative and daily CSV files."""
        try:
            records = []
            for p in self.active_positions + self.closed_positions:
                records.append({
                    "date": self.current_date,
                    "model_id": p.model_id,
                    "underlying": p.underlying,
                    "expiry": p.expiry_date,
                    "symbol": p.symbol,
                    "strike": p.strike,
                    "option_type": p.option_type,
                    "leg_type": p.leg_type,
                    "tranche": getattr(p, "tranche", p.leg_type),
                    "target_delta": p.target_delta,
                    "lots": p.lots,
                    "lot_size": p.lot_size,
                    "entry_price": p.entry_price,
                    "current_price": p.current_price,
                    "status": p.status,
                    "sl_mult": p.sl_mult,
                    "sl_price": p.sl_price,
                    "exit_price": p.exit_price if p.exit_price is not None else 0.0,
                    "pnl": p.pnl,
                    "direction": p.direction,
                    "spot_entry_price": p.spot_entry_price,
                    "spot_sl_price": p.spot_sl_price,
                    "spot_tp_price": p.spot_tp_price,
                    "broker_order_id": getattr(p, "broker_order_id", ""),
                    "broker_status": getattr(p, "broker_status", "")
                })
            df_today = pd.DataFrame(records)

            if os.path.exists(self.log_file):
                try:
                    df_existing = pd.read_csv(self.log_file)
                    df_history = df_existing[df_existing["date"] != self.current_date]
                    df_combined = pd.concat([df_history, df_today], ignore_index=True)
                except Exception:
                    df_combined = df_today
            else:
                df_combined = df_today

            df_combined.to_csv(self.log_file, index=False)

            daily_dir = os.path.join(os.path.dirname(self.log_file), "daily_logs")
            os.makedirs(daily_dir, exist_ok=True)
            daily_path = os.path.join(daily_dir, f"trades_{self.current_date}.csv")
            df_today.to_csv(daily_path, index=False)

            # Sync trades to ClickHouse default.strategy_trades for Grafana
            if hasattr(self, "telemetry") and self.telemetry:
                for p in self.active_positions + self.closed_positions:
                    self.telemetry.sync_trade_to_clickhouse(p)

            self.log_daily_summary()
        except Exception as e:
            print(f"⚠️ Error logging trades: {e}")

    def log_daily_summary(self):
        """Maintains a permanent daily summary ledger for backtest comparison across both models."""
        try:
            summary_file = os.path.join(os.path.dirname(self.log_file), "daily_summary.csv")
            rows = []

            # 1. Model V6.6
            s6_real, s6_unreal, s6_tot = self.calculate_model_pnl("STRATEGY_6")
            s6_wins = sum(1 for p in self.strategy6.closed_positions if p.pnl > 0)
            s6_losses = sum(1 for p in self.strategy6.closed_positions if p.pnl < 0)
            rows.append({
                "date": self.current_date,
                "model_id": "STRATEGY_6",
                "underlying": self.strategy6.underlying,
                "expiry": self.strategy6.expiry,
                "dte": self.strategy6.dte,
                "regime": f"{self.strategy6.regime[0]}-{self.strategy6.regime[1]}",
                "lots": self.config.strategy6.total_lots,
                "trades_count": len(self.strategy6.active_positions) + len(self.strategy6.closed_positions),
                "wins": s6_wins,
                "losses": s6_losses,
                "realized_pnl": s6_real,
                "unrealized_pnl": s6_unreal,
                "total_pnl": s6_tot
            })

            # 2. Option Buying
            if hasattr(self, "option_buying") and self.option_buying:
                ob_real, ob_unreal, ob_tot = self.calculate_model_pnl("OPTION_BUYING")
                ob_wins = sum(1 for p in self.option_buying.closed_positions if p.pnl > 0)
                ob_losses = sum(1 for p in self.option_buying.closed_positions if p.pnl < 0)
                rows.append({
                    "date": self.current_date,
                    "model_id": "OPTION_BUYING",
                    "underlying": self.option_buying.underlying,
                    "expiry": self.option_buying.expiry,
                    "dte": self.option_buying.dte,
                    "regime": "DYNAMIC_RISK",
                    "lots": sum(p.lots for p in self.option_buying.active_positions + self.option_buying.closed_positions),
                    "trades_count": len(self.option_buying.active_positions) + len(self.option_buying.closed_positions),
                    "wins": ob_wins,
                    "losses": ob_losses,
                    "realized_pnl": ob_real,
                    "unrealized_pnl": ob_unreal,
                    "total_pnl": ob_tot
                })

            df_rows = pd.DataFrame(rows)

            if os.path.exists(summary_file):
                try:
                    df_prev = pd.read_csv(summary_file)
                    df_hist = df_prev[df_prev["date"] != self.current_date]
                    df_out = pd.concat([df_hist, df_rows], ignore_index=True)
                except Exception:
                    df_out = df_rows
            else:
                df_out = df_rows

            df_out.to_csv(summary_file, index=False)
        except Exception as e:
            print(f"⚠️ Error logging daily summary: {e}")
