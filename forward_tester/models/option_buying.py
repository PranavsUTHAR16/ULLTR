# forward_tester/models/option_buying.py
"""
Model V8 Volatility Option Buying Engine:
- Target Underlying: NIFTY 50 Front Weekly Options.
- Strike Selection: Closest to 155 premium, strictly <= 155.0.
- Dynamic Risk Sizing: 2 to 20 lots across 5 quantitative factors.
- Signal Mechanics: Fused SDHO Kinematics & GEX Gamma Wall Breakouts / Mean Reversion.
- Strict 5-Minute Candle Close Execution: TWAP-cross, gamma wall SL, and 15:00 EOD exits.
- No tick-by-tick stops; intra-candle ticks only update live MTM.
"""

import os
import sys
import logging
from datetime import datetime, date
from typing import Dict, List, Optional, Any, Tuple
import numpy as np
import pandas as pd

logger = logging.getLogger("OptionBuying")

from forward_tester.models.base_model import BaseTradingModel
from forward_tester.position import ForwardTestPosition
from forward_tester.config import OptionBuyingConfig


def compute_dynamic_lots(
    engine_type: str,
    opt_type: str,
    entry_time_str: str,
    day_trade_num: int,
    entry_premium: float,
    min_lots: int = 2,
    max_lots: int = 20,
) -> int:
    """
    Computes 5-Factor quantitative dynamic risk lot sizing for Option Buying.
    1. Engine Conviction: BREAKOUT (+7 pts) vs GWALL_MR (+2 pts)
    2. Option Type Asymmetry: PE (+4 pts) vs CE (+2 pts)
    3. Time-of-Day Liquidity Surge: <=10:30 (+4 pts), <=11:45 (+2 pts), else 0
    4. Day Trade Sequence: Trade 1 (+3 pts) vs Trade 2 (0 pts)
    5. Strike Premium Proximity to 155: >=145 (+2 pts), >=135 (+1 pt), else 0
    Total score clipped to [min_lots, max_lots].
    """
    score = 0
    # 1. Engine Conviction
    if engine_type == "BREAKOUT":
        score += 7
    else:
        score += 2

    # 2. Option Type Volatility Asymmetry (Puts benefit from Vega expansion)
    if opt_type == "PE":
        score += 4
    else:
        score += 2

    # 3. Time-of-Day Liquidity Surge
    if entry_time_str <= "10:30":
        score += 4
    elif entry_time_str <= "11:45":
        score += 2
    else:
        score += 0

    # 4. Day Trade Sequence
    if day_trade_num == 1:
        score += 3
    else:
        score += 0

    # 5. Strike Premium Proximity to 155
    if entry_premium >= 145.0:
        score += 2
    elif entry_premium >= 135.0:
        score += 1
    else:
        score += 0

    return int(np.clip(score, min_lots, max_lots))


class OptionBuyingModel(BaseTradingModel):
    """
    Model V8 Volatility Option Buying Strategy.
    Buys convex front-weekly NIFTY options (premium <= 155) on confirmed 5-minute candle signals.
    """

    def __init__(self, data_client: Any, config: Any):
        ob_config = getattr(config, "option_buying", config)
        super().__init__(
            model_id="OPTION_BUYING",
            name="Model V8 Volatility Buying Engine",
            data_client=data_client,
            config=ob_config,
        )
        self.underlying: str = getattr(self.config, "underlying", "NIFTY")
        self.expiry: str = ""
        self.dte: int = 0
        self.day_trade_count: int = 0
        self.max_trades_per_day: int = getattr(self.config, "max_trades_per_day", 2)
        self.max_premium: float = getattr(self.config, "max_premium", 155.0)
        self.min_lots: int = getattr(self.config, "min_lots", 2)
        self.max_lots: int = getattr(self.config, "max_lots", 20)
        self.lot_size: int = getattr(self.config, "nifty_lot_size", 65)

        # 5-minute bar cache for today
        self.bars_5m: List[Dict[str, Any]] = []
        self.current_spot_twap: float = 0.0
        self.current_ub_brk: float = 0.0
        self.current_lb_brk: float = 0.0
        self.current_call_wall: float = 0.0
        self.current_put_wall: float = 0.0
        self.current_pcr: float = 1.0

    def init_trading_day(self, trade_date: str) -> None:
        """Initializes day state, resolves front weekly NIFTY expiry, and resets 5m bar cache."""
        self.active_positions.clear()
        self.closed_positions.clear()
        self.day_trade_count = 0
        self.bars_5m.clear()

        try:
            self.current_date = datetime.strptime(trade_date, "%Y-%m-%d").date()
        except Exception:
            self.current_date = date.today()

        today_str = self.current_date.strftime("%Y-%m-%d")
        self.expiry = self.data_client.get_front_expiry(self.underlying, as_of_date=today_str)
        if self.expiry:
            exp_date = datetime.strptime(self.expiry, "%Y-%m-%d").date()
            self.dte = (exp_date - self.current_date).days
        else:
            self.dte = 0

        logger.info(
            f"Initialized OptionBuyingModel for {today_str} | Expiry: {self.expiry} (DTE: {self.dte})"
        )

    def _update_5m_indicators(self, bar: Dict[str, Any]):
        """Updates expanding TWAP, 1.5-sigma breakout bands, and gamma walls."""
        self.bars_5m.append(bar)
        closes = [b["close"] for b in self.bars_5m]
        n = len(closes)
        twap = float(np.mean(closes))
        std = float(np.std(closes)) if n > 1 else 15.0
        if std < 5.0:
            std = 15.0

        self.current_spot_twap = twap
        self.current_ub_brk = twap + 1.5 * std
        self.current_lb_brk = twap - 1.5 * std

        # Update gamma walls & PCR if provided in bar
        if "call_wall" in bar and bar["call_wall"] > 0:
            self.current_call_wall = float(bar["call_wall"])
        if "put_wall" in bar and bar["put_wall"] > 0:
            self.current_put_wall = float(bar["put_wall"])
        if "pcr" in bar and bar["pcr"] > 0:
            self.current_pcr = float(bar["pcr"])

    def on_5m_candle_close(
        self, current_time_str: str, spot_candle_5m: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Strictly evaluated on 5-minute candle completion.
        1. Checks exit conditions for any open Long Option positions (TWAP cross, Wall breach, 15:00 EOD).
        2. If capacity remains, evaluates new entry signals (Breakout or Mean Reversion).
        """
        if spot_candle_5m:
            self._update_5m_indicators(spot_candle_5m)

        # 1. Evaluate exits for active positions
        self._evaluate_5m_exits(current_time_str, spot_candle_5m)

        # If option buying is discontinued/disabled, do not enter any new positions
        if not getattr(self.config, "enabled", True):
            return None

        # 2. Hard cutoff for entries
        if current_time_str < self.config.entry_start_time or current_time_str > self.config.entry_end_time:
            return None

        # Check max trades per day and position limits
        if self.day_trade_count >= self.max_trades_per_day or len(self.active_positions) > 0:
            return None

        # 3. Evaluate signals on confirmed candle close
        return self._evaluate_5m_entries(current_time_str, spot_candle_5m)

    def _evaluate_5m_exits(
        self, current_time_str: str, spot_candle_5m: Optional[Dict[str, Any]]
    ):
        """Checks TWAP cross and wall breach exits strictly on 5-minute candle close."""
        if not self.active_positions:
            return

        c = spot_candle_5m.get("close", 0.0) if spot_candle_5m else 0.0
        h = spot_candle_5m.get("high", c) if spot_candle_5m else c
        l = spot_candle_5m.get("low", c) if spot_candle_5m else c
        twap = self.current_spot_twap

        for pos in list(self.active_positions):
            exit_now = False
            exit_reason = ""

            # Check hard EOD exit
            if current_time_str >= self.config.exit_time:
                exit_now = True
                exit_reason = "TIME_1500"

            # 1. Breakout Engine Exits
            elif "BREAKOUT" in pos.leg_type:
                if pos.option_type == "CE":
                    # Long Call exits when spot closes back below expanding TWAP
                    if twap > 0 and c < twap:
                        exit_now = True
                        exit_reason = "TWAP_CROSS"
                elif pos.option_type == "PE":
                    # Long Put exits when spot closes back above expanding TWAP
                    if twap > 0 and c > twap:
                        exit_now = True
                        exit_reason = "TWAP_CROSS"

            # 2. Gamma Wall Mean Reversion Engine Exits (Targets TWAP reversion, stops on wall breach)
            elif "GWALL_MR" in pos.leg_type:
                if pos.option_type == "CE":
                    # Long Call entered at Put Wall (below TWAP)
                    if twap > 0 and c >= twap:
                        exit_now = True
                        exit_reason = "TWAP_REVERSION"
                    elif pos.spot_sl_price > 0 and l <= pos.spot_sl_price:
                        exit_now = True
                        exit_reason = "WALL_BREACH_SL"
                elif pos.option_type == "PE":
                    # Long Put entered at Call Wall (above TWAP)
                    if twap > 0 and c <= twap:
                        exit_now = True
                        exit_reason = "TWAP_REVERSION"
                    elif pos.spot_sl_price > 0 and h >= pos.spot_sl_price:
                        exit_now = True
                        exit_reason = "WALL_BREACH_SL"

            # 3. Fallback for generic BUY positions
            elif pos.option_type == "CE":
                if twap > 0 and c < twap:
                    exit_now = True
                    exit_reason = "TWAP_CROSS"
                elif pos.spot_sl_price > 0 and l <= pos.spot_sl_price:
                    exit_now = True
                    exit_reason = "WALL_BREACH_SL"
            elif pos.option_type == "PE":
                if twap > 0 and c > twap:
                    exit_now = True
                    exit_reason = "TWAP_CROSS"
                elif pos.spot_sl_price > 0 and h >= pos.spot_sl_price:
                    exit_now = True
                    exit_reason = "WALL_BREACH_SL"

            if exit_now:
                # Fetch option close/LTP for exit
                cur_px = self.data_client.get_option_ltp(pos.symbol) if hasattr(self.data_client, "get_option_ltp") else 0.0
                if cur_px <= 0:
                    cur_px = pos.current_price

                pos.status = exit_reason
                pos.exit_price = cur_px
                pos.exit_time = current_time_str
                pos.pnl = pos._calc_pnl(cur_px)

                self.active_positions.remove(pos)
                self.closed_positions.append(pos)
                logger.info(
                    f"Option Buying Exit: [{pos.symbol}] {pos.option_type} @ ₹{cur_px:.2f} | "
                    f"Reason: {exit_reason} | PnL: ₹{pos.pnl:+,.2f}"
                )

    def _evaluate_5m_entries(
        self, current_time_str: str, spot_candle_5m: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Evaluates Breakout and Mean Reversion entries on confirmed 5-min close."""
        if not spot_candle_5m:
            return None

        o = float(spot_candle_5m.get("open", 0.0))
        h = float(spot_candle_5m.get("high", 0.0))
        l = float(spot_candle_5m.get("low", 0.0))
        c = float(spot_candle_5m.get("close", 0.0))

        if c <= 0:
            return None

        ub = self.current_ub_brk
        lb = self.current_lb_brk
        cw = self.current_call_wall
        pw = self.current_put_wall
        pcr_imb = abs(self.current_pcr - 1.0)

        signal_type = None
        engine_type = None
        spot_sl = 0.0

        # 1. Breakout Signal: Price expands outside 1.5-sigma band AND PCR has directional imbalance (>= 0.20)
        if pcr_imb >= self.config.pcr_imbalance_thresh:
            if ub > 0 and c > ub:
                signal_type = "CE"
                engine_type = "BREAKOUT"
                spot_sl = self.current_spot_twap
            elif lb > 0 and c < lb:
                signal_type = "PE"
                engine_type = "BREAKOUT"
                spot_sl = self.current_spot_twap

        # 2. Mean Reversion Signal: Wall rejection if no breakout, spread >= 150, and PCR is not runaway trending (< 0.25)
        elif cw > 0 and pw > 0 and (cw - pw) >= self.config.gwall_spread_min and pcr_imb < self.config.pcr_mr_thresh:
            # Bearish rejection at Call Wall -> Buy PE
            if h >= (cw - self.config.gwall_proximity) and c <= cw and (h - c >= 3.0 or c < o):
                signal_type = "PE"
                engine_type = "GWALL_MR"
                spot_sl = cw + self.config.gwall_sl_offset
            # Bullish bounce at Put Wall -> Buy CE
            elif l <= (pw + self.config.gwall_proximity) and c >= pw and (c - l >= 3.0 or c > o):
                signal_type = "CE"
                engine_type = "GWALL_MR"
                spot_sl = pw - self.config.gwall_sl_offset

        if not signal_type:
            return None

        return self._execute_option_buy_order(
            signal_type=signal_type,
            engine_type=engine_type,
            entry_time_str=current_time_str,
            spot_px=c,
            spot_sl=spot_sl,
        )

    def _execute_option_buy_order(
        self,
        signal_type: str,
        engine_type: str,
        entry_time_str: str,
        spot_px: float,
        spot_sl: float,
    ) -> Optional[Dict[str, Any]]:
        """Queries contract <= 155 premium, computes dynamic sizing, and opens long position."""
        if not self.expiry:
            today_str = self.current_date.strftime("%Y-%m-%d")
            self.expiry = self.data_client.get_front_expiry(self.underlying, as_of_date=today_str)
            if not self.expiry:
                logger.warning("Option Buying Failed: No valid front expiry found.")
                return None

        # Find option closest to 155 premium, strictly <= 155.0
        best_opt = self.data_client.find_option_closest_to_premium(
            underlying=self.underlying,
            expiry=self.expiry,
            option_type=signal_type,
            target_premium=self.max_premium,
            max_premium=self.max_premium,
        )

        if not best_opt or best_opt.get("ltp", 0.0) <= 0.0:
            logger.warning(
                f"Option Buying: Could not find candidate contract for {signal_type} <= {self.max_premium}"
            )
            return None

        entry_prem = float(best_opt["ltp"])
        self.day_trade_count += 1

        # Dynamic risk sizing
        lots = compute_dynamic_lots(
            engine_type=engine_type,
            opt_type=signal_type,
            entry_time_str=entry_time_str,
            day_trade_num=self.day_trade_count,
            entry_premium=entry_prem,
            min_lots=self.min_lots,
            max_lots=self.max_lots,
        )

        position = ForwardTestPosition(
            model_id=self.model_id,
            underlying=self.underlying,
            expiry_date=self.expiry,
            symbol=str(best_opt["symbol"]),
            strike=float(best_opt["strike"]),
            option_type=signal_type,
            leg_type=f"{engine_type}_BUY",
            target_delta=float(best_opt.get("delta", 0.35)),
            entry_price=entry_prem,
            current_price=entry_prem,
            lots=lots,
            lot_size=self.lot_size,
            sl_mult=0.0,
            sl_price=0.0,  # Strict candle close TWAP / Wall SL
            delta=float(best_opt.get("delta", 0.35)),
            status="OPEN",
            direction="BUY",
            spot_entry_price=spot_px,
            spot_sl_price=spot_sl,
        )

        self.active_positions.append(position)
        logger.info(
            f"🎯 Option Buying Entry: Bought {signal_type} Strike {position.strike} @ ₹{entry_prem:.2f} "
            f"({lots} Lots / {position.total_qty} Qty) | Engine: {engine_type} | Trade #{self.day_trade_count}"
        )

        return {
            "action": "BUY",
            "model_id": self.model_id,
            "symbol": position.symbol,
            "strike": position.strike,
            "option_type": position.option_type,
            "lots": position.lots,
            "entry_price": position.entry_price,
            "engine": engine_type,
        }

    def update_and_monitor(self, current_time_str: str) -> List[ForwardTestPosition]:
        """
        Updates live prices and MTM for active positions.
        Strictly does NOT trigger exits on tick updates (evaluated strictly on 5m candle close).
        """
        for pos in self.active_positions:
            cur_px = self.data_client.get_option_ltp(pos.symbol) if hasattr(self.data_client, "get_option_ltp") else 0.0
            if cur_px <= 0:
                cur_px = pos.current_price
            pos.update_price(cur_px)
        return []

    def execute_eod_squareoff(self, exit_time_str: str = "15:00") -> List[ForwardTestPosition]:
        """EOD market squareoff for all open long options."""
        eod_closed = []
        for pos in list(self.active_positions):
            pos.status = "EOD_EXIT"
            cur_px = self.data_client.get_option_ltp(pos.symbol) if hasattr(self.data_client, "get_option_ltp") else 0.0
            if cur_px <= 0:
                cur_px = pos.current_price
            pos.exit_price = cur_px
            pos.exit_time = exit_time_str
            pos.pnl = pos._calc_pnl(cur_px)
            self.active_positions.remove(pos)
            self.closed_positions.append(pos)
            eod_closed.append(pos)
        return eod_closed
