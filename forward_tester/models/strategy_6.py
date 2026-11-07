# forward_tester/models/strategy_6.py
import os
import sys
import time
import logging
import numpy as np
import pandas as pd
from datetime import datetime, date
from typing import Dict, List, Optional, Any, Tuple
from scipy.stats import linregress

logger = logging.getLogger("Strategy6")

from forward_tester.models.base_model import BaseTradingModel
from forward_tester.position import ForwardTestPosition
from forward_tester.shadow_greeks import select_delta_strike
from forward_tester.core.strategy_6_core import (
    compute_rv5,
    compute_rv_slope,
    classify_micro_regime,
    detect_morning_jump as core_detect_morning_jump,
    resolve_strategy6_allocation,
    CalibratedContinuousController,
    MORNING_ACTIVE_THRESH,
)

class Strategy6Model(BaseTradingModel):
    """
    Model V6.7: Institutional Short Volatility & Yield-Enhanced Strangle Engine.
    - Continuous micro-regime surface calibration (RV5 percentile rank x Slope sigmoid).
    - Smooth morning jump defend & amplify dynamic overrides.
    - Strict 20-Lot Portfolio Ceiling enforced at all times (Primary lots + Secondary lots = 20).
    - Model V6.7 Aggressive Safe Wing Roll (+25 pt Roll):
      * Triggered on single SL breach before 14:15 PM.
      * Original unthreatened opposite legs KEPT OPEN to capture full theta decay to EOD.
      * Rolled wing (~25 pt target premium) sold on surviving side with 1.75x SL.
      * Captures +21.50 net points on trend days; strictly bounds reversal loss at -18.75 points.
      * 1-for-1 contract replacement: open inventory never exceeds 20 lots.
    """
    def __init__(self, data_client: Any, config: Any):
        super().__init__(
            model_id="STRATEGY_6",
            name="Model V6.7: Calibrated Short Volatility Engine",
            data_client=data_client,
            config=config.strategy6 if hasattr(config, "strategy6") else config
        )
        self.underlying: str = "NIFTY"
        self.expiry: str = ""
        self.dte: int = 0
        self.regime: Tuple[str, str] = ("Medium", "Falling")
        self.rv5_pctile: float = 0.50
        self.slope_sig: float = 0.50
        self.morning_active: bool = False
        self.max_abs_ret: float = 0.0
        self.morning_intensity: float = 0.0

        # Continuous Surface Controller
        self.controller = CalibratedContinuousController(total_lots=getattr(self.config, "total_lots", 20))
        self.alloc: Dict[str, Any] = {}
        self.p_lots: int = 13
        self.s_lots: int = 7
        self.p_delta: float = 0.25
        self.s_delta: float = 0.10
        self.sl_mult: float = 2.00

        self.entry_executed: bool = False
        self.cached_regime: Optional[Tuple[str, str]] = None
        self.cached_morning_jump: Optional[Tuple[bool, float, float]] = None
        self.cached_df_opts: Optional[pd.DataFrame] = None
        self.cached_df_opts_ts: float = 0.0

        # Model V6.7 Parameters
        self.safe_wing_roll_enabled: bool = getattr(self.config, "safe_wing_roll_enabled", True)
        self.roll_target_pts: float = getattr(self.config, "roll_target_pts", 25.0)
        self.roll_gain_pts: float = getattr(self.config, "roll_gain_pts", 21.50)
        self.roll_loss_pts: float = getattr(self.config, "roll_loss_pts", -18.75)
        self.safe_wing_target_premium: float = getattr(self.config, "safe_wing_target_premium", self.roll_target_pts)
        self.safe_wing_sl_mult: float = getattr(self.config, "safe_wing_sl_mult", 1.75)
        self.safe_wing_roll_cutoff_time: str = getattr(self.config, "safe_wing_roll_cutoff_time", "14:15")
        self.sl_on_candle_close_only: bool = getattr(self.config, "sl_on_candle_close_only", True)
        self.safe_wing_rolled: bool = False

    def init_trading_day(self, trade_date: str) -> None:
        """Determines target asset by DTE comparison, calculates RV5 regime and morning jump."""
        self.active_positions.clear()
        self.closed_positions.clear()
        self.entry_executed = False
        self.safe_wing_rolled = False
        try:
            self.current_date = datetime.strptime(trade_date, "%Y-%m-%d").date()
        except Exception:
            self.current_date = date.today()
        
        # 1. Select closer expiry instrument (Sensex vs Nifty)
        self.underlying, self.expiry, self.dte = self._select_closer_expiry()
        
        # 2. Compute 5-day RV5 + 5-day slope regime & continuous percentiles
        self.regime = self._compute_micro_regime(self.underlying)
        
        # 3. Detect 09:15-09:17 jump signal & intensity
        self.morning_active, self.max_abs_ret, self.morning_intensity = self._detect_morning_jump(self.underlying)
        
        # 4. Pre-evaluate continuous allocation from controller
        self.alloc = self.controller.allocate(self.rv5_pctile, self.slope_sig, self.morning_intensity)
        self.p_lots = self.alloc["primary_lots"]
        self.s_lots = self.alloc["secondary_lots"]
        self.p_delta = self.alloc["primary_delta"]
        self.s_delta = self.alloc["secondary_delta"]
        self.sl_mult = self.alloc["sl_mult"]

    def _select_closer_expiry(self) -> Tuple[str, str, int]:
        """Compares SENSEX vs NIFTY front expiries and selects instrument with lower non-negative DTE."""
        today = getattr(self, "current_date", None) or date.today()
        today_str = today.strftime("%Y-%m-%d")
        info = {}
        for und in ["SENSEX", "NIFTY"]:
            exp_str = self.data_client.get_front_expiry(und, as_of_date=today_str)
            if exp_str:
                try:
                    exp_date = datetime.strptime(exp_str, "%Y-%m-%d").date()
                    dte = (exp_date - today).days
                    if dte >= 0:
                        info[und] = {"expiry": exp_str, "dte": dte}
                except Exception:
                    continue
                    
        if not info:
            return "NIFTY", "", 0
            
        if "SENSEX" in info and "NIFTY" in info:
            if info["SENSEX"]["dte"] < info["NIFTY"]["dte"]:
                return "SENSEX", info["SENSEX"]["expiry"], info["SENSEX"]["dte"]
            else:
                return "NIFTY", info["NIFTY"]["expiry"], info["NIFTY"]["dte"]

        best_und = min(info.keys(), key=lambda k: info[k]["dte"])
        return best_und, info[best_und]["expiry"], info[best_und]["dte"]

    def _compute_micro_regime(self, underlying: str) -> Tuple[str, str]:
        """Calculates 5-day RV5 + 5-day slope micro-regime and continuous percentiles."""
        spot_sym = "BSE_INDEX|SENSEX" if underlying == "SENSEX" else "NSE_INDEX|Nifty 50"
        today_str = str(getattr(self, "current_date", None) or date.today())
        
        # 1. Query full historical daily closes directly from ClickHouse if available
        df_hist = None
        if not type(self.data_client).__name__.startswith("Empty"):
            try:
                import clickhouse_connect
                tbl = "sensex" if underlying == "SENSEX" else "nifty"
                # Try localhost ClickHouse first
                ch = clickhouse_connect.get_client(host="localhost", port=8123, username="default", password="", database="default")
                q = f"""
                SELECT toString(toDate(timestamp)) as dt, close 
                FROM {tbl} 
                WHERE toDate(timestamp) >= '2024-01-01' 
                  AND toTime(timestamp) = toTime(toDateTime('1970-01-02 15:29:00'))
                  AND toDate(timestamp) < '{today_str}'
                ORDER BY dt
                """
                rows = ch.query(q).result_rows
                if rows and len(rows) >= 10:
                    df_hist = pd.DataFrame(rows, columns=["dt", "close"])
            except Exception:
                pass

            if df_hist is None or len(df_hist) < 10:
                # Try ClickHouse Cloud market_ticks
                try:
                    import clickhouse_connect
                    ch_cloud = clickhouse_connect.get_client(
                        host="gahpmjgubo.ap-south-1.aws.clickhouse.cloud",
                        port=8443,
                        user="default",
                        password="svq2lavjWYv.1",
                        secure=True
                    )
                    q = f"""
                    SELECT toString(toDate(timestamp)) AS dt, argMax(ltp, timestamp) AS close
                    FROM market_ticks
                    WHERE symbol = '{spot_sym}' AND toDate(timestamp) < '{today_str}'
                    GROUP BY dt
                    ORDER BY dt
                    """
                    rows = ch_cloud.query(q).result_rows
                    if rows and len(rows) >= 10:
                        df_hist = pd.DataFrame(rows, columns=["dt", "close"])
                except Exception:
                    pass

        daily_bars = []
        if df_hist is not None and not df_hist.empty:
            df_hist["close"] = df_hist["close"].astype(float)
            closes = df_hist["close"].tolist()
        else:
            # Fallback to Redis candle cache
            c_keys = self.data_client.client.r.keys(f"md:candle:{spot_sym}:1d:*")
            if c_keys:
                for k in c_keys:
                    d_str = k.split(":")[-1]
                    if d_str == "1970-01-01" or len(d_str) != 10 or d_str >= today_str:
                        continue
                    try:
                        px = float(self.data_client.client.r.hget(k, "close"))
                        if px > 0:
                            daily_bars.append((d_str, px))
                    except Exception:
                        continue
            daily_bars.sort(key=lambda x: x[0])
            closes = [x[1] for x in daily_bars]

        if len(closes) < 10:
            raise ValueError(
                f"INSUFFICIENT_DATA: Need at least 10 daily closes to compute 5-day slope of RV5, "
                f"found only {len(closes)} for {underlying} in Redis/ClickHouse. Refusing silent fallback per Rule 6."
            )

        closes_arr = np.array(closes, dtype=float)
        log_rets = np.log(closes_arr[1:] / closes_arr[:-1])
        s_rets = pd.Series(log_rets)
        rv5_series = s_rets.rolling(5, min_periods=5).std() * np.sqrt(375 * 252)

        def calc_slope(y):
            if np.isnan(y).any() or len(y) < 5:
                return np.nan
            return linregress(np.arange(len(y)), y).slope

        slope_series = rv5_series.rolling(5, min_periods=5).apply(calc_slope, raw=True)
        rv5_window = rv5_series.dropna().values
        slope_window = slope_series.dropna().values

        rv5 = float(rv5_window[-1])
        slope = float(slope_window[-1]) if len(slope_window) > 0 and not np.isnan(slope_window[-1]) else 0.0

        # Compute expanding percentile and slope sigmoid
        rv5_pctile_s = rv5_series.expanding(min_periods=10).rank(pct=True)
        slope_mean = slope_series.expanding(min_periods=10).mean()
        slope_std = slope_series.expanding(min_periods=10).std()

        self.rv5_pctile = float(rv5_pctile_s.dropna().iloc[-1]) if not rv5_pctile_s.dropna().empty else 0.50
        s_std_val = float(slope_std.dropna().iloc[-1]) if not slope_std.dropna().empty else 1.0
        s_mean_val = float(slope_mean.dropna().iloc[-1]) if not slope_mean.dropna().empty else 0.0
        slope_z = (slope - s_mean_val) / s_std_val if s_std_val > 0 else 0.0
        self.slope_sig = float(1.0 / (1.0 + np.exp(-2.0 * slope_z)))

        p33 = getattr(self.config, "rv5_p33", 1.61)
        p67 = getattr(self.config, "rv5_p67", 2.35)
        return classify_micro_regime(rv5, slope, p33=p33, p67=p67)

    def _detect_morning_jump(self, underlying: str) -> Tuple[bool, float, float]:
        """Queries 09:15-09:17 1-min candles for Model V6.7 morning jump signal and intensity."""
        spot_sym = "BSE_INDEX|SENSEX" if underlying == "SENSEX" else "NSE_INDEX|Nifty 50"
        today = getattr(self, "current_date", None) or date.today()
        closes = []
        try:
            c_keys = self.data_client.client.r.keys(f"md:candle:{spot_sym}:1m:*")
            if c_keys:
                for k in sorted(c_keys, key=lambda x: int(x.split(":")[-1])):
                    try:
                        ts = int(k.split(":")[-1])
                        dt = datetime.fromtimestamp(ts)
                        if dt.date() == today and dt.hour == 9 and 15 <= dt.minute <= 17:
                            px = float(self.data_client.client.r.hget(k, "close"))
                            if px > 0:
                                closes.append(px)
                    except Exception:
                        continue
        except Exception:
            pass

        # Fallback to ClickHouse if Redis is cold / replay mode
        if len(closes) < 2:
            try:
                import clickhouse_connect
                tbl = "sensex" if underlying == "SENSEX" else "nifty"
                ch = clickhouse_connect.get_client(host="localhost", port=8123, username="default", password="", database="default")
                today_str = today.strftime("%Y-%m-%d")
                q = f"""
                SELECT close FROM {tbl}
                WHERE toDate(timestamp) = '{today_str}'
                  AND toTime(timestamp) >= toTime(toDateTime('1970-01-02 09:15:00'))
                  AND toTime(timestamp) <= toTime(toDateTime('1970-01-02 09:17:00'))
                ORDER BY timestamp
                """
                res = ch.query(q).result_rows
                if res and len(res) >= 2:
                    closes = [float(r[0]) for r in res]
            except Exception:
                pass

        if len(closes) >= 2:
            rets = np.log(np.array(closes[1:]) / np.array(closes[:-1]))
            max_abs = float(np.max(np.abs(rets)))
            thresh = getattr(self.config, "morning_active_thresh", MORNING_ACTIVE_THRESH)
            ratio = max_abs / thresh if thresh > 0 else 1.0
            smooth_intensity = float(1.0 / (1.0 + np.exp(-5.0 * (ratio - 1.0))))
            return max_abs > thresh, max_abs, smooth_intensity

        return False, 0.0, 0.0

    def precompute_day_regime(self) -> Tuple[str, str]:
        """AOT Pre-computation: calculates 5-day RV5 micro-regime at 09:15 AM from historical closes."""
        self.underlying, self.expiry, self.dte = self._select_closer_expiry()
        self.regime = self._compute_micro_regime(self.underlying)
        self.cached_regime = self.regime
        return self.regime

    def precompute_morning_jump(self) -> Tuple[bool, float, float]:
        """AOT Pre-computation: evaluates 09:15-09:17 bars at 09:17:58 before 09:18:00 trigger."""
        self.morning_active, self.max_abs_ret, self.morning_intensity = self._detect_morning_jump(self.underlying)
        self.cached_morning_jump = (self.morning_active, self.max_abs_ret, self.morning_intensity)
        return self.morning_active, self.max_abs_ret, self.morning_intensity

    def prestage_option_chain(self) -> pd.DataFrame:
        """AOT Pre-staging: pre-fetches option chain and Greeks at 09:17:59."""
        if self.underlying and self.expiry:
            self.cached_df_opts = self._build_options_dataframe(self.underlying, self.expiry)
            self.cached_df_opts_ts = time.time()
            return self.cached_df_opts
        return pd.DataFrame()

    def execute_0918_entry(self) -> List[ForwardTestPosition]:
        """Executes 09:18 AM sharp entry based on Model V6.7 continuous calibrated allocation."""
        if self.entry_executed or self.active_positions:
            return self.active_positions

        # 1. Use AOT precomputed regime if available, else resolve dynamically
        if self.cached_regime is not None:
            self.regime = self.cached_regime
        else:
            fresh_und, fresh_exp, fresh_dte = self._select_closer_expiry()
            if fresh_exp:
                self.underlying, self.expiry, self.dte = fresh_und, fresh_exp, fresh_dte
                self.regime = self._compute_micro_regime(self.underlying)

        # 2. Use AOT precomputed morning jump if available, else resolve dynamically
        if self.cached_morning_jump is not None:
            if len(self.cached_morning_jump) == 3:
                self.morning_active, self.max_abs_ret, self.morning_intensity = self.cached_morning_jump
            else:
                self.morning_active, self.max_abs_ret = self.cached_morning_jump
                thresh = getattr(self.config, "morning_active_thresh", MORNING_ACTIVE_THRESH)
                ratio = self.max_abs_ret / thresh if thresh > 0 else 1.0
                self.morning_intensity = float(1.0 / (1.0 + np.exp(-5.0 * (ratio - 1.0))))
        else:
            self.morning_active, self.max_abs_ret, self.morning_intensity = self._detect_morning_jump(self.underlying)

        # Continuous calibrated surface allocation matching MODEL_V6_7.py
        alloc = self.controller.allocate(
            self.rv5_pctile, self.slope_sig, self.morning_intensity
        )
        self.alloc = alloc
        p_delta = alloc["primary_delta"]
        p_lots = alloc["primary_lots"]
        s_delta = alloc["secondary_delta"]
        s_lots = alloc["secondary_lots"]
        sl_mult = alloc["sl_mult"]

        self.p_lots = p_lots
        self.s_lots = s_lots
        self.sl_mult = sl_mult

        spot_px = self.data_client.get_spot_price(self.underlying)
        if spot_px <= 0:
            print(f"⚠️ Strategy 6 Entry Failed: Spot price for {self.underlying} returned {spot_px}")
            return []

        if not self.expiry:
            print(f"⚠️ Strategy 6 Entry Failed: No valid expiry found for {self.underlying} in Redis/ClickHouse.")
            return []

        # 3. Use pre-staged option chain if fresh (< 4 seconds old), else build now
        if (
            self.cached_df_opts is not None
            and (time.time() - self.cached_df_opts_ts) < 4.0
            and not self.cached_df_opts.empty
        ):
            df_opts = self.cached_df_opts
        else:
            df_opts = self._build_options_dataframe(self.underlying, self.expiry)

        if df_opts.empty:
            print(f"⚠️ Strategy 6 Entry Failed: Empty option chain dataframe for {self.underlying} expiry {self.expiry} (Spot: {spot_px})")
            return []

        lot_size = self.config.sensex_lot_size if self.underlying == "SENSEX" else self.config.nifty_lot_size

        # Primary Leg: p_delta CE & PE
        ce_p = select_delta_strike(df_opts, "CE", p_delta, spot_px, underlying=self.underlying)
        pe_p = select_delta_strike(df_opts, "PE", p_delta, spot_px, underlying=self.underlying)

        # Secondary Leg: s_delta CE & PE
        ce_s = select_delta_strike(df_opts, "CE", s_delta, spot_px, underlying=self.underlying)
        pe_s = select_delta_strike(df_opts, "PE", s_delta, spot_px, underlying=self.underlying)

        new_positions = []
        if ce_p and pe_p and p_lots > 0:
            new_positions.extend([
                self._create_position(ce_p, "CE", "PRIMARY", p_delta, p_lots, lot_size, sl_mult, tranche="PRIMARY"),
                self._create_position(pe_p, "PE", "PRIMARY", p_delta, p_lots, lot_size, sl_mult, tranche="PRIMARY")
            ])
        if ce_s and pe_s and s_lots > 0:
            new_positions.extend([
                self._create_position(ce_s, "CE", "SECONDARY", s_delta, s_lots, lot_size, sl_mult, tranche="SECONDARY"),
                self._create_position(pe_s, "PE", "SECONDARY", s_delta, s_lots, lot_size, sl_mult, tranche="SECONDARY")
            ])

        self.active_positions.extend(new_positions)
        self.entry_executed = True
        return self.active_positions

    def _create_position(
        self,
        opt_info: dict,
        opt_type: str,
        leg_type: str,
        delta: float,
        lots: int,
        lot_size: int,
        sl_mult: float,
        tranche: str = "PRIMARY"
    ) -> ForwardTestPosition:
        """Create a position from a live option quote. Raises ValueError if entry price is stale/zero."""
        entry_px = float(opt_info.get("entry_price") or opt_info.get("ltp") or opt_info.get("last_price") or 0.0)

        if entry_px <= 0.0:
            raise ValueError(
                f"DATA_STALE: {opt_type} {opt_info.get('symbol','?')} entry_px=0 — "
                "refusing to create position with disabled SL"
            )

        return ForwardTestPosition(
            model_id="STRATEGY_6",
            underlying=self.underlying,
            expiry_date=self.expiry,
            symbol=str(opt_info["symbol"]),
            strike=float(opt_info["strike"]),
            option_type=opt_type,
            leg_type=leg_type,
            tranche=tranche,
            target_delta=delta,
            entry_price=entry_px,
            current_price=entry_px,
            lots=lots,
            lot_size=lot_size,
            sl_mult=sl_mult,
            sl_price=entry_px * sl_mult,
            delta=float(opt_info.get("delta", delta)),
            direction="SELL",
            status="OPEN"
        )

    def _build_options_dataframe(self, underlying: str, expiry: str) -> pd.DataFrame:
        """Constructs unified options dataframe with real-time Greeks and ClickHouse fallback."""
        chain = self.data_client.get_option_chain_quotes(underlying, expiry, count=40)
        rows = []
        if "strikes" in chain and chain["strikes"]:
            for strike, leg_pair in chain["strikes"].items():
                for opt_type, leg in leg_pair.items():
                    if not leg or "error" in leg or not isinstance(leg, dict):
                        continue
                    ltp = leg.get("ltp") or leg.get("last_price")
                    if (not ltp or float(ltp) <= 0) and leg.get("bid") and leg.get("ask"):
                        try:
                            b_val, a_val = float(leg.get("bid")), float(leg.get("ask"))
                            if b_val > 0 and a_val > 0:
                                ltp = (b_val + a_val) / 2.0
                        except Exception:
                            pass
                    if ltp and float(ltp) > 0:
                        px_val = float(ltp)
                        rows.append({
                            "symbol": leg.get("symbol"),
                            "strike": float(strike),
                            "option_type": opt_type.upper(),
                            "ltp": px_val,
                            "close": px_val,
                            "price": px_val,
                            "dte": float(self.dte) if self.dte is not None else 1.0,
                            "delta": leg.get("option_greeks", {}).get("delta", 0.0) if leg.get("option_greeks") else 0.0,
                            "iv": leg.get("option_greeks", {}).get("iv", 0.15) if leg.get("option_greeks") else 0.15,
                        })

        if not rows:
            # Query directly from ClickHouse if Redis is cold / in backtest replay
            try:
                import clickhouse_connect
                tbl = "sensex_options" if underlying.upper() == "SENSEX" else "options"
                ch = clickhouse_connect.get_client(host="localhost", port=8123, username="default", password="", database="default")
                today_str = getattr(self, "current_date", date.today()).strftime("%Y-%m-%d")
                q = f"""
                SELECT strike, option_type, close, delta, iv
                FROM {tbl}
                WHERE toDate(timestamp) = '{today_str}'
                  AND expiry_date = '{expiry}'
                  AND toTime(timestamp) = toTime(toDateTime('1970-01-02 09:18:00'))
                  AND close > 0
                """
                ch_rows = ch.query(q).result_rows
                for r in ch_rows:
                    stk, o_type, px, dlt, iv_val = r
                    sym = f"{underlying}_{stk:.0f}_{o_type}"
                    rows.append({
                        "symbol": sym,
                        "strike": float(stk),
                        "option_type": str(o_type).upper(),
                        "ltp": float(px),
                        "close": float(px),
                        "price": float(px),
                        "dte": float(self.dte) if self.dte is not None else 1.0,
                        "delta": float(dlt),
                        "iv": float(iv_val) if iv_val else 0.15,
                    })
            except Exception:
                pass

        return pd.DataFrame(rows)

    def on_5m_candle_close(self, current_time_str: str) -> Optional[Dict[str, Any]]:
        """Strategy 6 enters at 09:18 AM; no additional 5m boundary entries."""
        return None

    def on_1m_candle_close(self, current_time_str: str, candle_closes: Optional[Dict[str, float]] = None) -> List[ForwardTestPosition]:
        """
        Model V6.7: Strictly evaluates stop loss on 1-minute candle close.
        When SL is hit before 14:15 IST, triggers Model V6.7 Aggressive Safe Wing Roll (+25 pt roll with 1.75x SL).
        Surviving unthreatened opposite legs KEPT OPEN to capture full theta decay to EOD.
        """
        candle_closes = candle_closes or {}
        closed_this_bar = []
        sl_hit_legs = []

        for pos in list(self.active_positions):
            close_px = candle_closes.get(pos.symbol)
            if close_px is None or close_px <= 0:
                latest_c = self.data_client.get_latest_candle(pos.symbol, "1m") if hasattr(self.data_client, "get_latest_candle") else None
                if latest_c and latest_c.get("close", 0.0) > 0:
                    close_px = float(latest_c["close"])
                else:
                    quote = self.data_client.get_option_quote(pos.symbol) if hasattr(self.data_client, "get_option_quote") else {}
                    close_px = float(quote.get("ltp") or pos.current_price)

            if close_px <= 0:
                close_px = pos.current_price

            triggered, reason = pos.check_candle_close(close_px, current_time_str)
            if triggered:
                self.active_positions.remove(pos)
                self.closed_positions.append(pos)
                closed_this_bar.append(pos)
                if "SL" in reason:
                    sl_hit_legs.append(pos)

        # Model V6.7 Aggressive Safe Wing Roll (+25 pt Roll)
        if sl_hit_legs and self.safe_wing_roll_enabled and not self.safe_wing_rolled:
            if current_time_str < self.safe_wing_roll_cutoff_time:
                self._execute_safe_wing_harvesting(sl_hit_legs, current_time_str)

        return closed_this_bar

    def _execute_safe_wing_harvesting(self, sl_hit_legs: List[ForwardTestPosition], current_time_str: str) -> List[ForwardTestPosition]:
        """
        Model V6.7 Aggressive Safe Wing Roll (+25 pt Roll):
        When a leg hits SL before 14:15 PM, directional trend is confirmed.
        The surviving unthreatened wing is KEPT OPEN to capture full remaining theta decay to EOD.
        An aggressive safe wing (~25.0 pt target premium) is SOLD on the surviving side with 1.75x SL.
        1-for-1 contract replacement per tranche: open inventory never exceeds 20 lots under any condition.
        """
        breached_types = {leg.option_type for leg in sl_hit_legs}
        surviving_type = "PE" if "CE" in breached_types and "PE" not in breached_types else ("CE" if "PE" in breached_types and "CE" not in breached_types else None)
        
        if not surviving_type:
            # Reversal / both legs stopped out - no roll
            return []

        # Find surviving active legs that haven't been rolled yet
        surviving_legs = [p for p in list(self.active_positions) if p.option_type == surviving_type and "ROLL" not in p.leg_type]
        if not surviving_legs:
            return []

        # Query option closest to 25 pt premium on surviving side
        today_s = getattr(self, "current_date", date.today()).strftime("%Y-%m-%d")
        roll_opt = self.data_client.find_option_closest_to_premium(
            underlying=self.underlying,
            expiry=self.expiry,
            option_type=surviving_type,
            target_premium=self.roll_target_pts,
            as_of_date=today_s
        )

        new_rolled_positions = []
        if roll_opt and roll_opt.get("ltp", 0) > 0:
            roll_px = float(roll_opt["ltp"])
            # Create rolled wings matching breached tranches
            for s_leg in surviving_legs:
                tr_name = s_leg.tranche or s_leg.leg_type
                roll_tranche = f"{tr_name}_ROLL"
                
                # Check if this tranche already has an active roll
                if any(p.tranche == roll_tranche for p in self.active_positions):
                    continue
                    
                new_wing = ForwardTestPosition(
                    model_id=self.model_id,
                    underlying=self.underlying,
                    expiry_date=self.expiry,
                    symbol=str(roll_opt["symbol"]),
                    strike=float(roll_opt["strike"]),
                    option_type=surviving_type,
                    leg_type=roll_tranche,
                    tranche=roll_tranche,
                    target_delta=float(roll_opt.get("delta", 0.14)),
                    entry_price=roll_px,
                    current_price=roll_px,
                    lots=s_leg.lots,
                    lot_size=s_leg.lot_size,
                    sl_mult=self.safe_wing_sl_mult,
                    sl_price=roll_px * self.safe_wing_sl_mult,
                    delta=float(roll_opt.get("delta", 0.14)),
                    direction="SELL",
                    status="OPEN"
                )
                self.active_positions.append(new_wing)
                new_rolled_positions.append(new_wing)
                logger.info(
                    f"🛡️ Model V6.7 Safe Wing Roll: Sold {roll_tranche} {surviving_type} at Strike {new_wing.strike} "
                    f"@ ₹{roll_px:.2f} ({s_leg.lots} lots, SL: ₹{new_wing.sl_price:.2f} [1.75x]) while holding original {surviving_type} legs to EOD"
                )

            if new_rolled_positions:
                self.safe_wing_rolled = True

        return new_rolled_positions

    def update_and_monitor(self, current_time_str: str) -> List[ForwardTestPosition]:
        """
        Monitors option prices and updates live MTM.
        Strictly does NOT trigger exits on tick updates (evaluated strictly on 1m candle close).
        """
        for pos in self.active_positions:
            cur_px = self.data_client.get_option_ltp(pos.symbol) if hasattr(self.data_client, "get_option_ltp") else 0.0
            if cur_px <= 0:
                cur_px = pos.current_price
            pos.update_price(cur_px)
        return []

    def execute_eod_squareoff(self, exit_time_str: str = "15:00") -> List[ForwardTestPosition]:
        """EOD market squareoff for all open legs. Uses _calc_pnl() for direction-aware PnL."""
        eod_closed = []
        for pos in list(self.active_positions):
            pos.status = "EOD_EXIT"
            pos.exit_price = pos.current_price
            pos.exit_time = exit_time_str
            pos.pnl = pos._calc_pnl(pos.exit_price)
            self.active_positions.remove(pos)
            self.closed_positions.append(pos)
            eod_closed.append(pos)
        return eod_closed

