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
    resolve_strategy6_allocation
)

class Strategy6Model(BaseTradingModel):
    """
    Model 1: Strategy 6 (Volatility-Adaptive Micro-Regime x Morning Jump Engine).
    Scales to 10 Lots (650 Qty Nifty / 200 Qty Sensex) to fit within 20-Lot Portfolio Cap.
    """
    def __init__(self, data_client: Any, config: Any):
        super().__init__(
            model_id="STRATEGY_6",
            name="Strategy 6: Volatility-Adaptive Regime Engine",
            data_client=data_client,
            config=config.strategy6 if hasattr(config, "strategy6") else config
        )
        self.underlying: str = "NIFTY"
        self.expiry: str = ""
        self.dte: int = 0
        self.regime: Tuple[str, str] = ("Medium", "Falling")
        self.p_lots: int = 15
        self.s_lots: int = 5
        self.sl_mult: float = 2.0
        self.morning_active: bool = False
        self.max_abs_ret: float = 0.0
        self.entry_executed: bool = False
        self.cached_regime: Optional[Tuple[str, str]] = None
        self.cached_morning_jump: Optional[Tuple[bool, float]] = None
        self.cached_df_opts: Optional[pd.DataFrame] = None
        self.cached_df_opts_ts: float = 0.0

        # Model V6.6 Parameters
        self.safe_wing_roll_enabled: bool = getattr(self.config, "safe_wing_roll_enabled", True)
        self.safe_wing_target_premium: float = getattr(self.config, "safe_wing_target_premium", 12.0)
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
        
        # 2. Compute 5-day RV5 + 5-day slope regime
        self.regime = self._compute_micro_regime(self.underlying)
        
        # 3. Detect 09:15-09:17 jump signal
        self.morning_active, self.max_abs_ret = self._detect_morning_jump(self.underlying)
        
        # 4. Initialize default lots from regime
        alloc_lr = getattr(self.config, "alloc_lr", {}) if hasattr(self, "config") else {}
        lot_alloc = alloc_lr.get(self.regime, (15, 5, 2.00))
        self.p_lots = int(lot_alloc[0])
        self.s_lots = int(lot_alloc[1])
        self.sl_mult = float(lot_alloc[2])

    def _select_closer_expiry(self) -> Tuple[str, str, int]:
        """Compares SENSEX vs NIFTY front expiries and selects instrument with lower non-negative DTE."""
        today = getattr(self, "current_date", None) or date.today()
        today_str = today.strftime("%Y-%m-%d")
        info = {}
        for und in ["SENSEX", "NIFTY"]:
            exp_str = self.data_client.get_front_expiry(und, as_of_date=today_str)
            if exp_str:
                exp_date = datetime.strptime(exp_str, "%Y-%m-%d").date()
                dte = (exp_date - today).days
                if dte >= 0:
                    info[und] = {"expiry": exp_str, "dte": dte}
                    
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
        """Calculates 5-day RV5 + 5-day slope micro-regime from Redis/ClickHouse candle cache."""
        spot_sym = "BSE_INDEX|SENSEX" if underlying == "SENSEX" else "NSE_INDEX|Nifty 50"
        today_str = str(getattr(self, "current_date", None) or date.today())
        c_keys = self.data_client.client.r.keys(f"md:candle:{spot_sym}:1d:*")
        daily_bars = []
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

        if len(closes) < 10 and not type(self.data_client).__name__.startswith("Empty"):
            # Rehydrate daily bars from ClickHouse Cloud into Redis (strictly prior completed days)
            try:
                import clickhouse_connect
                ch_client = clickhouse_connect.get_client(
                    host="uwmxpy364g.ap-south-1.aws.clickhouse.cloud",
                    port=8443,
                    user="default",
                    password="WqJbsqU5_Odq4",
                    secure=True
                )
                q = f"""
                SELECT 
                    toString(toDate(timestamp)) AS dt,
                    argMax(ltp, timestamp) AS close,
                    sum(volume) AS volume
                FROM market_ticks
                WHERE symbol = '{spot_sym}' AND toDate(timestamp) < '{today_str}'
                GROUP BY dt
                ORDER BY dt DESC
                LIMIT 20
                """
                rows = ch_client.query(q).result_rows
                if rows:
                    r_obj = getattr(self.data_client.client, "r", None)
                    if r_obj and hasattr(r_obj, "pipeline"):
                        pipe = r_obj.pipeline()
                        for row in rows:
                            d_str = str(row[0])
                            k = f"md:candle:{spot_sym}:1d:{d_str}"
                            pipe.hset(k, mapping={"close": str(row[1]), "volume": str(row[2])})
                            daily_bars.append((d_str, float(row[1])))
                        pipe.execute()
                    else:
                        for row in rows:
                            d_str = str(row[0])
                            daily_bars.append((d_str, float(row[1])))
                    # Deduplicate and sort
                    daily_dict = {d: px for d, px in daily_bars}
                    daily_bars = sorted(daily_dict.items(), key=lambda x: x[0])
                    closes = [x[1] for x in daily_bars]
            except Exception as exc:
                logger.warning("Failed to rehydrate daily closes from ClickHouse: %s", exc)

        if len(closes) < 10:
            raise ValueError(
                f"INSUFFICIENT_DATA: Need at least 10 daily closes to compute 5-day slope of RV5, "
                f"found only {len(closes)} for {underlying} in Redis. Refusing silent fallback per Rule 6."
            )

        closes_arr = np.array(closes, dtype=float)
        log_rets = np.log(closes_arr[1:] / closes_arr[:-1])
        s_rets = pd.Series(log_rets)
        rv5_series = s_rets.rolling(5, min_periods=5).std() * np.sqrt(375 * 252)
        rv5_window = rv5_series.dropna().values
        if len(rv5_window) < 5:
            raise ValueError(f"INSUFFICIENT_DATA: Need 5 rolling RV5 values, got {len(rv5_window)}")

        rv5 = float(rv5_window[-1])
        slope = compute_rv_slope(rv5_window[-5:])
        p33 = getattr(self.config, "rv5_p33", 1.61)
        p67 = getattr(self.config, "rv5_p67", 2.35)
        return classify_micro_regime(rv5, slope, p33=p33, p67=p67)

    def _detect_morning_jump(self, underlying: str) -> Tuple[bool, float]:
        """Queries 09:15-09:17 1-min candles for Strategy 6 morning jump signal."""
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

        if len(closes) >= 2:
            rets = np.log(np.array(closes[1:]) / np.array(closes[:-1]))
            max_abs = float(np.max(np.abs(rets)))
            return max_abs > self.config.morning_active_thresh, max_abs
        return False, 0.0

    def precompute_day_regime(self) -> Tuple[str, str]:
        """AOT Pre-computation: calculates 5-day RV5 micro-regime at 09:15 AM from historical closes."""
        self.underlying, self.expiry, self.dte = self._select_closer_expiry()
        self.regime = self._compute_micro_regime(self.underlying)
        self.cached_regime = self.regime
        return self.regime

    def precompute_morning_jump(self) -> Tuple[bool, float]:
        """AOT Pre-computation: evaluates 09:15-09:17 bars at 09:17:58 before 09:18:00 trigger."""
        self.morning_active, self.max_abs_ret = self._detect_morning_jump(self.underlying)
        self.cached_morning_jump = (self.morning_active, self.max_abs_ret)
        return self.morning_active, self.max_abs_ret

    def prestage_option_chain(self) -> pd.DataFrame:
        """AOT Pre-staging: pre-fetches option chain and Greeks at 09:17:59."""
        if self.underlying and self.expiry:
            self.cached_df_opts = self._build_options_dataframe(self.underlying, self.expiry)
            self.cached_df_opts_ts = time.time()
            return self.cached_df_opts
        return pd.DataFrame()

    def execute_0918_entry(self) -> List[ForwardTestPosition]:
        """Executes 09:18 AM sharp entry based on regime allocation scaled to 20 lots (<0.2ms path)."""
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
            self.morning_active, self.max_abs_ret = self.cached_morning_jump
        else:
            self.morning_active, self.max_abs_ret = self._detect_morning_jump(self.underlying)

        lot_alloc = self.config.alloc_lr.get(self.regime, (15, 5, 2.00))
        # Full 20 Lots Allocation (Primary lots + Secondary lots = 20)
        p_lots = int(lot_alloc[0])
        s_lots = int(lot_alloc[1])
        sl_mult = float(lot_alloc[2])

        if self.morning_active:
            if self.regime in self.config.morning_amplify_keys:
                if self.regime == ('High', 'Rising'):
                    p_lots, s_lots, sl_mult = 13, 7, 2.00
                elif self.regime == ('Low', 'Falling'):
                    p_lots, s_lots, sl_mult = 14, 6, 1.75
                elif self.regime == ('Medium', 'Falling'):
                    p_lots, s_lots, sl_mult = 15, 5, 2.00
                else:
                    p_lots, s_lots, sl_mult = 15, 5, 2.00
            elif self.regime in self.config.morning_defend_keys:
                p_lots, s_lots, sl_mult = 5, 15, 1.75

        self.p_lots = p_lots
        self.s_lots = s_lots
        self.sl_mult = sl_mult

        spot_px = self.data_client.get_spot_price(self.underlying)
        if spot_px <= 0:
            print(f"⚠️ Strategy 6 Entry Failed: Spot price for {self.underlying} returned {spot_px}")
            return []

        if not self.expiry:
            print(f"⚠️ Strategy 6 Entry Failed: No valid expiry found for {self.underlying} in Redis.")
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

        # Primary Leg: 0.25Δ CE & PE
        ce_p = select_delta_strike(df_opts, "CE", 0.25, spot_px, underlying=self.underlying)
        pe_p = select_delta_strike(df_opts, "PE", 0.25, spot_px, underlying=self.underlying)

        # Secondary Leg: 0.10Δ CE & PE
        ce_s = select_delta_strike(df_opts, "CE", 0.10, spot_px, underlying=self.underlying)
        pe_s = select_delta_strike(df_opts, "PE", 0.10, spot_px, underlying=self.underlying)

        new_positions = []
        if ce_p and pe_p and p_lots > 0:
            new_positions.extend([
                self._create_position(ce_p, "CE", "PRIMARY", 0.25, p_lots, lot_size, sl_mult),
                self._create_position(pe_p, "PE", "PRIMARY", 0.25, p_lots, lot_size, sl_mult)
            ])
        if ce_s and pe_s and s_lots > 0:
            new_positions.extend([
                self._create_position(ce_s, "CE", "SECONDARY", 0.10, s_lots, lot_size, sl_mult),
                self._create_position(pe_s, "PE", "SECONDARY", 0.10, s_lots, lot_size, sl_mult)
            ])

        self.active_positions.extend(new_positions)
        self.entry_executed = True
        return self.active_positions

    def _create_position(self, opt_info: dict, opt_type: str, leg_type: str, delta: float, lots: int, lot_size: int, sl_mult: float) -> ForwardTestPosition:
        """Create a position from a live option quote. Raises ValueError if entry price is stale/zero."""
        entry_px = float(opt_info.get("entry_price") or opt_info.get("ltp") or opt_info.get("last_price") or 0.0)

        # BUG-21 FIX: Zero entry price silently disables SL forever (sl_price = 0*mult = 0).
        # Refuse to create the position — DATA_STALE should block entries, not create uncapped risk.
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
            target_delta=delta,
            entry_price=entry_px,
            current_price=entry_px,
            lots=lots,
            lot_size=lot_size,
            sl_mult=sl_mult,
            sl_price=entry_px * sl_mult,
            delta=float(opt_info.get("delta", delta)),
            status="OPEN"
        )


    def _build_options_dataframe(self, underlying: str, expiry: str) -> pd.DataFrame:
        """Constructs unified options dataframe with real-time Greeks."""
        chain = self.data_client.get_option_chain_quotes(underlying, expiry, count=25)
        if "strikes" not in chain or not chain["strikes"]:
            return pd.DataFrame()

        rows = []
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
                        "delta": leg.get("option_greeks", {}).get("delta", 0.0) if leg.get("option_greeks") else 0.0,
                        "iv": leg.get("option_greeks", {}).get("iv", 0.15) if leg.get("option_greeks") else 0.15,
                    })
        return pd.DataFrame(rows)

    def on_5m_candle_close(self, current_time_str: str) -> Optional[Dict[str, Any]]:
        """Strategy 6 enters at 09:18 AM; no additional 5m boundary entries."""
        return None

    def on_1m_candle_close(self, current_time_str: str, candle_closes: Optional[Dict[str, float]] = None) -> List[ForwardTestPosition]:
        """
        Model V6.6: Strictly evaluates stop loss on 1-minute candle close.
        Intra-candle ticks only update MTM telemetry, never trigger SL.
        When SL is hit before 14:15 IST, triggers Safe Wing Harvesting (+12 pt roll with 1.75x SL).
        """
        candle_closes = candle_closes or {}
        closed_this_bar = []
        sl_hit_legs = []

        for pos in list(self.active_positions):
            # 1. Determine confirmed 1m candle close price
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

            # 2. Strictly evaluate SL / Take-Profit on confirmed candle close
            triggered, reason = pos.check_candle_close(close_px, current_time_str)
            if triggered:
                self.active_positions.remove(pos)
                self.closed_positions.append(pos)
                closed_this_bar.append(pos)
                if "SL" in reason:
                    sl_hit_legs.append(pos)

        # 3. Model V6.6 Safe Wing Harvesting
        # If an SL was hit before 14:15 IST and safe wing has not yet rolled:
        if sl_hit_legs and self.safe_wing_roll_enabled and not self.safe_wing_rolled:
            if current_time_str < self.safe_wing_roll_cutoff_time:
                harvested = self._execute_safe_wing_harvesting(sl_hit_legs, current_time_str)
                closed_this_bar.extend(harvested)

        return closed_this_bar

    def _execute_safe_wing_harvesting(self, sl_hit_legs: List[ForwardTestPosition], current_time_str: str) -> List[ForwardTestPosition]:
        """
        Model V6.6 Safe Wing Harvesting:
        Closes unthreatened surviving wing and rolls to a safe ~12 pt strike with 1.75x SL.
        """
        breached_types = {leg.option_type for leg in sl_hit_legs}
        surviving_type = "PE" if "CE" in breached_types and "PE" not in breached_types else ("CE" if "PE" in breached_types and "CE" not in breached_types else None)
        
        if not surviving_type:
            # Reversal / both legs stopped out - no roll
            return []

        surviving_legs = [p for p in list(self.active_positions) if p.option_type == surviving_type and p.leg_type != "ROLLED_WING"]
        if not surviving_legs:
            return []

        total_lots = sum(p.lots for p in surviving_legs)
        lot_size = surviving_legs[0].lot_size
        harvested_legs = []

        # Harvest existing unthreatened wings
        for p in surviving_legs:
            p.status = "WING_HARVESTED"
            p.exit_price = p.current_price
            p.exit_time = current_time_str
            p.pnl = p._calc_pnl(p.exit_price)
            if p in self.active_positions:
                self.active_positions.remove(p)
            self.closed_positions.append(p)
            harvested_legs.append(p)

        # Query option closest to 12 pt premium
        roll_opt = self.data_client.find_option_closest_to_premium(
            underlying=self.underlying,
            expiry=self.expiry,
            option_type=surviving_type,
            target_premium=self.safe_wing_target_premium
        )

        if roll_opt and roll_opt.get("ltp", 0) > 0:
            roll_px = float(roll_opt["ltp"])
            new_wing = ForwardTestPosition(
                model_id=self.model_id,
                underlying=self.underlying,
                expiry_date=self.expiry,
                symbol=str(roll_opt["symbol"]),
                strike=float(roll_opt["strike"]),
                option_type=surviving_type,
                leg_type="ROLLED_WING",
                target_delta=float(roll_opt.get("delta", 0.05)),
                entry_price=roll_px,
                current_price=roll_px,
                lots=total_lots,
                lot_size=lot_size,
                sl_mult=self.safe_wing_sl_mult,
                sl_price=roll_px * self.safe_wing_sl_mult,
                delta=float(roll_opt.get("delta", 0.05)),
                status="OPEN"
            )
            self.active_positions.append(new_wing)
            self.safe_wing_rolled = True
            logger.info(
                f"🛡️ Safe Wing Harvested: Rolled {surviving_type} to Strike {new_wing.strike} "
                f"@ ₹{roll_px:.2f} ({total_lots} lots, SL: ₹{new_wing.sl_price:.2f} [1.75x])"
            )

        return harvested_legs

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
            # BUG-24 FIX: was `(entry - exit) * qty` which is correct only for SHORT positions.
            # _calc_pnl() correctly handles both BUY (exit-entry) and SHORT (entry-exit) legs.
            pos.pnl = pos._calc_pnl(pos.exit_price)
            self.active_positions.remove(pos)
            self.closed_positions.append(pos)
            eod_closed.append(pos)
        return eod_closed

