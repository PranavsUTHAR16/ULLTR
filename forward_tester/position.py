from dataclasses import dataclass
from typing import Optional, Tuple

@dataclass
class ForwardTestPosition:
    """Represents a trading position leg for forward testing."""
    model_id: str               # 'STRATEGY_6', 'ULTRA_TSMOM', or 'DYNAMIC_DTE'
    underlying: str
    expiry_date: str
    symbol: str
    strike: float
    option_type: str            # 'CE' or 'PE'
    leg_type: str               # 'PRIMARY', 'SECONDARY', 'AGGRESSIVE', 'DEFENSIVE', 'ATM', 'DYNAMIC_DTE'
    target_delta: float         # e.g., 0.50, 0.45, 0.35, 0.25, 0.20, 0.10
    entry_price: float
    current_price: float
    lots: int
    lot_size: int
    sl_mult: float              # e.g., 1.75, 2.00 (0.0 for spot-based SL)
    sl_price: float             # entry_price * sl_mult or spot SL
    target_price: float = 0.0   # e.g., Take Profit price (0.0 if disabled)
    delta: float = 0.0
    status: str = "OPEN"        # 'OPEN', 'SL_HIT', 'TARGET_HIT', 'TP_HIT', 'TSMOM_EXIT', 'EOD_EXIT', 'WING_ROLLED'
    exit_price: Optional[float] = None
    exit_time: Optional[str] = None
    pnl: float = 0.0
    
    # Dynamic DTE Spot-Engine Fields
    direction: str = ""         # 'BUY' (Short PE or Long CE) or 'SELL' (Short CE or Long PE)
    spot_entry_price: float = 0.0
    spot_sl_price: float = 0.0
    spot_tp_price: float = 0.0

    # Model V6.7 Tranche Architecture
    tranche: str = "PRIMARY"    # 'PRIMARY', 'SECONDARY', 'PRIMARY_ROLL', 'SECONDARY_ROLL'

    # Broker Execution Telemetry
    broker_order_id: str = ""
    broker_status: str = ""     # 'FILLED', 'MARGIN_REJECTED', 'ORDER_ERROR', 'SIMULATED'

    @property
    def total_qty(self) -> int:
        return self.lots * self.lot_size

    @property
    def is_buy(self) -> bool:
        if "BUY" in self.leg_type:
            return True
        if "SELL" in self.leg_type or "PRIMARY" in self.leg_type or "SECONDARY" in self.leg_type or "ROLL" in self.leg_type or "WING" in self.leg_type:
            return False
        return getattr(self, "direction", "") == "BUY"

    def _calc_pnl(self, exit_price: float) -> float:
        if self.is_buy:
            return (exit_price - self.entry_price) * self.total_qty
        else:
            return (self.entry_price - exit_price) * self.total_qty

    def update_price(self, new_price: float) -> Tuple[bool, str]:
        """
        Updates live current price and recalculates unrealized MTM PnL.
        NOTE: Strictly does NOT trigger SL or Target on intra-candle ticks / streaming quotes.
        SL and Target triggers are evaluated strictly on candle close via check_candle_close().
        """
        if self.status != "OPEN":
            return False, ""
            
        self.current_price = new_price
        self.pnl = self._calc_pnl(self.current_price)
        return False, ""

    def check_candle_close(self, candle_close_price: float, timestamp_str: Optional[str] = None) -> Tuple[bool, str]:
        """
        Strictly evaluates Stop Loss and Profit Target breaches ON CONFIRMED CANDLE CLOSE.
        Returns (triggered: bool, reason: str).
        """
        if self.status != "OPEN":
            return False, ""

        self.current_price = candle_close_price
        self.pnl = self._calc_pnl(self.current_price)

        # 1. Stop Loss breach check strictly on candle close
        if self.sl_mult > 0 and self.sl_price > 0:
            if self.is_buy and candle_close_price <= self.sl_price:
                self.status = "SL_HIT"
                self.exit_price = candle_close_price
                self.exit_time = timestamp_str
                self.pnl = self._calc_pnl(self.exit_price)
                return True, "SL_HIT"
            elif not self.is_buy and candle_close_price >= self.sl_price:
                self.status = "SL_HIT"
                self.exit_price = candle_close_price
                self.exit_time = timestamp_str
                self.pnl = self._calc_pnl(self.exit_price)
                return True, "SL_HIT"

        # 2. Profit Target breach check strictly on candle close
        if self.target_price > 0:
            if self.is_buy and candle_close_price >= self.target_price:
                self.status = "TARGET_HIT"
                self.exit_price = candle_close_price
                self.exit_time = timestamp_str
                self.pnl = self._calc_pnl(self.exit_price)
                return True, "TARGET_HIT"
            elif not self.is_buy and candle_close_price <= self.target_price:
                self.status = "TARGET_HIT"
                self.exit_price = candle_close_price
                self.exit_time = timestamp_str
                self.pnl = self._calc_pnl(self.exit_price)
                return True, "TARGET_HIT"

        return False, ""

    def close_eod(self, exit_price: float):
        """Closes position at EOD market exit price."""
        self.close_position(exit_price, reason="EOD_EXIT")

    def close_position(self, exit_price: float, reason: str = "EOD_EXIT"):
        """Closes position with specified exit price and reason."""
        if self.status == "OPEN":
            self.status = reason
            self.exit_price = exit_price
            self.current_price = exit_price
            self.pnl = self._calc_pnl(exit_price)


# Backward compatibility aliases
Strategy6Position = ForwardTestPosition
ShadowPosition = ForwardTestPosition

