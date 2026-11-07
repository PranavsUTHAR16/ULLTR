# forward_tester/telemetry.py
"""
High-throughput, non-blocking Tick-by-Tick PnL Telemetry Streamer.
Buffers sub-second MTM snapshots and flushes them in micro-batches to ClickHouse (default.strategy_tick_pnl)
for real-time Grafana dashboarding.
"""

import os
import time
import logging
import threading
from collections import deque
from datetime import datetime
from typing import List, Optional, Any, Dict

logger = logging.getLogger("TickPnLTelemetry")

# Central ClickHouse Cloud cluster configuration (matching clickhouse_streamer.py)
DEFAULT_CH_HOST = os.environ.get("CLICKHOUSE_HOST", "gahpmjgubo.ap-south-1.aws.clickhouse.cloud")
DEFAULT_CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8443"))
DEFAULT_CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
DEFAULT_CH_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "svq2lavjWYv.1")
DEFAULT_CH_DB = os.environ.get("CLICKHOUSE_DATABASE", "default")


def _parse_date(val: Any) -> Any:
    """Parses date string or object into a datetime.date object for ClickHouse."""
    from datetime import date as d_cls
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, d_cls):
        return val
    if isinstance(val, str) and len(val) == 10 and "-" in val:
        try:
            return datetime.strptime(val, "%Y-%m-%d").date()
        except Exception:
            pass
    return datetime.now().date()


class TickPnLTelemetryStreamer:
    """
    Asynchronous, non-blocking telemetry emitter.
    Buffers tick PnL records and writes them in batches to ClickHouse.
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        secure: Optional[bool] = None,
        flush_interval_sec: float = 0.500,
        min_emit_interval_sec: float = 0.250,
        enabled: bool = True,
    ):
        self.enabled = enabled
        self.host = host or DEFAULT_CH_HOST
        self.port = port or DEFAULT_CH_PORT
        self.username = username or DEFAULT_CH_USER
        self.password = password if password is not None else DEFAULT_CH_PASS
        self.database = database or DEFAULT_CH_DB
        self.secure = secure if secure is not None else (self.port == 8443 or "clickhouse.cloud" in self.host)
        self.flush_interval_sec = flush_interval_sec
        self.min_emit_interval_sec = min_emit_interval_sec

        self.buffer = deque()
        self.leg_buffer = deque()
        self.trade_buffer = deque()
        self.lock = threading.Lock()
        self.running = False
        self.worker_thread: Optional[threading.Thread] = None
        self.client: Optional[Any] = None

        self._last_emit_time: float = 0.0
        self._last_trade_sync_time: float = 0.0
        self._last_total_pnl: Dict[str, float] = {}

        if self.enabled:
            self._init_client_and_worker()

    def _init_client_and_worker(self):
        """Initializes ClickHouse client connection and background batch flush thread."""
        try:
            import clickhouse_connect
            self.client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                database=self.database,
                secure=self.secure,
            )
            self.running = True
            self.worker_thread = threading.Thread(target=self._flush_loop, daemon=True, name="TickPnLFlushWorker")
            self.worker_thread.start()
            logger.info(f"TickPnLTelemetryStreamer connected to ClickHouse {self.host}:{self.port}/{self.database} (secure={self.secure})")
        except Exception as e:
            logger.warning(f"Could not connect TickPnLTelemetryStreamer to ClickHouse: {e}. Telemetry disabled.")
            self.enabled = False

    def record_pnl(
        self,
        model_id: str,
        realized_pnl: float,
        unrealized_pnl: float,
        total_pnl: float,
        total_lots: int = 0,
        active_legs: int = 0,
        spot_price: float = 0.0,
        spot_twap: float = 0.0,
        upper_band: float = 0.0,
        lower_band: float = 0.0,
        call_wall: float = 0.0,
        put_wall: float = 0.0,
        pcr: float = 1.0,
        entry_premium: float = 0.0,
        option_price: float = 0.0,
        option_strike: float = 0.0,
        option_type: str = "",
        signal_engine: str = "",
        timestamp: Optional[datetime] = None,
    ):
        """Enqueues a single enriched tick PnL record into the buffer."""
        if not self.enabled or not self.running:
            return

        ts = timestamp or datetime.now()
        with self.lock:
            self.buffer.append([
                ts,
                model_id,
                float(realized_pnl),
                float(unrealized_pnl),
                float(total_pnl),
                int(total_lots),
                int(active_legs),
                float(spot_price),
                float(spot_twap),
                float(upper_band),
                float(lower_band),
                float(call_wall),
                float(put_wall),
                float(pcr),
                float(entry_premium),
                float(option_price),
                float(option_strike),
                str(option_type),
                str(signal_engine),
            ])

    def record_leg_pnl(
        self,
        model_id: str,
        leg_name: str,
        symbol: str,
        strike: float,
        option_type: str,
        leg_type: str,
        direction: str,
        lots: int,
        lot_size: int,
        entry_price: float,
        current_price: float,
        sl_price: float,
        pnl: float,
        status: str,
        timestamp: Optional[datetime] = None,
    ):
        """Enqueues an individual option leg tick PnL record."""
        if not self.enabled or not self.running:
            return

        ts = timestamp or datetime.now()
        with self.lock:
            self.leg_buffer.append([
                ts,
                model_id,
                leg_name,
                symbol,
                float(strike),
                option_type,
                leg_type,
                direction,
                int(lots),
                int(lot_size),
                float(entry_price),
                float(current_price),
                float(sl_price),
                float(pnl),
                status
            ])

    def emit_engine_snapshot(self, engine: Any, force: bool = False):
        """
        Calculates and enqueues tick-by-tick snapshot for all models and portfolio combined.
        Throttled to min_emit_interval_sec unless force is True or PnL changed.
        """
        if not self.enabled or not self.running:
            return

        now_t = time.time()
        # 1. Calculate PnLs
        s6_real, s6_unreal, s6_tot = engine.calculate_model_pnl("STRATEGY_6")
        ob_enabled = (
            getattr(getattr(engine, "config", None), "option_buying", None)
            and getattr(engine.config.option_buying, "enabled", False)
            and hasattr(engine, "option_buying")
            and engine.option_buying is not None
        )
        if ob_enabled:
            ob_real, ob_unreal, ob_tot = engine.calculate_model_pnl("OPTION_BUYING")
        else:
            ob_real, ob_unreal, ob_tot = 0.0, 0.0, 0.0

        comb_real = s6_real + ob_real
        comb_unreal = s6_unreal + ob_unreal
        comb_tot = s6_tot + ob_tot

        # Check if PnL changed or if interval elapsed
        pnl_changed = (
            abs(comb_tot - self._last_total_pnl.get("COMBINED", -999999.0)) > 0.01
            or abs(s6_tot - self._last_total_pnl.get("STRATEGY_6", -999999.0)) > 0.01
            or (ob_enabled and abs(ob_tot - self._last_total_pnl.get("OPTION_BUYING", -999999.0)) > 0.01)
        )

        if not force and not pnl_changed and (now_t - self._last_emit_time) < self.min_emit_interval_sec:
            return

        now_dt = datetime.now()
        spot_px = 0.0
        try:
            spot_px = float(engine.data_client.get_spot_price("NIFTY"))
        except Exception:
            pass

        # Counts
        s6_lots = engine.config.strategy6.total_lots if hasattr(engine, "config") else 20
        s6_legs = len(engine.strategy6.active_positions) if hasattr(engine, "strategy6") else 0

        ob_lots = sum(p.lots for p in engine.option_buying.active_positions) if getattr(engine, "option_buying", None) is not None else 0
        ob_legs = len(engine.option_buying.active_positions) if getattr(engine, "option_buying", None) is not None else 0

        comb_lots = s6_lots + ob_lots
        comb_legs = s6_legs + ob_legs

        # Option Buying detailed setup metrics
        ob_twap = float(getattr(engine.option_buying, "current_spot_twap", 0.0)) if getattr(engine, "option_buying", None) is not None else 0.0
        ob_ub = float(getattr(engine.option_buying, "current_ub_brk", 0.0)) if getattr(engine, "option_buying", None) is not None else 0.0
        ob_lb = float(getattr(engine.option_buying, "current_lb_brk", 0.0)) if getattr(engine, "option_buying", None) is not None else 0.0
        ob_cw = float(getattr(engine.option_buying, "current_call_wall", 0.0)) if getattr(engine, "option_buying", None) is not None else 0.0
        ob_pw = float(getattr(engine.option_buying, "current_put_wall", 0.0)) if getattr(engine, "option_buying", None) is not None else 0.0
        ob_pcr = float(getattr(engine.option_buying, "current_pcr", 1.0)) if getattr(engine, "option_buying", None) is not None else 1.0
        ob_ep = 0.0
        ob_px = 0.0
        ob_stk = 0.0
        ob_type = ""
        ob_engine = "MONITORING_5M" if ob_enabled else "DISABLED"
        if getattr(engine, "option_buying", None) is not None and engine.option_buying.active_positions:
            p_ob = engine.option_buying.active_positions[0]
            ob_ep = float(p_ob.entry_price)
            ob_px = float(p_ob.current_price)
            ob_stk = float(p_ob.strike)
            ob_type = str(p_ob.option_type)
            ob_engine = str(p_ob.leg_type)
        elif getattr(engine, "option_buying", None) is not None and engine.option_buying.closed_positions:
            p_ob = engine.option_buying.closed_positions[-1]
            ob_engine = str(p_ob.status)

        # Record records
        self.record_pnl(
            "STRATEGY_6", s6_real, s6_unreal, s6_tot, s6_lots, s6_legs, spot_px,
            timestamp=now_dt
        )
        if ob_enabled:
            self.record_pnl(
                "OPTION_BUYING", ob_real, ob_unreal, ob_tot, ob_lots, ob_legs, spot_px,
                spot_twap=ob_twap, upper_band=ob_ub, lower_band=ob_lb, call_wall=ob_cw, put_wall=ob_pw,
                pcr=ob_pcr, entry_premium=ob_ep, option_price=ob_px, option_strike=ob_stk,
                option_type=ob_type, signal_engine=ob_engine, timestamp=now_dt
            )
        self.record_pnl(
            "MODEL_V8_COMBINED", comb_real, comb_unreal, comb_tot, comb_lots, comb_legs, spot_px,
            timestamp=now_dt
        )

        # 3. Record sub-second leg-wise tick PnL for all active and closed positions
        for pos in getattr(engine, "active_positions", []):
            dir_str = "BUY" if pos.is_buy else "SELL"
            leg_lbl = f"{pos.leg_type} {int(pos.strike)} {pos.option_type}"
            self.record_leg_pnl(
                model_id=pos.model_id,
                leg_name=leg_lbl,
                symbol=pos.symbol,
                strike=pos.strike,
                option_type=pos.option_type,
                leg_type=pos.leg_type,
                direction=dir_str,
                lots=pos.lots,
                lot_size=pos.lot_size,
                entry_price=pos.entry_price,
                current_price=pos.current_price,
                sl_price=pos.sl_price,
                pnl=pos.pnl,
                status=pos.status,
                timestamp=now_dt,
            )

        for pos in getattr(engine, "closed_positions", []):
            dir_str = "BUY" if pos.is_buy else "SELL"
            leg_lbl = f"{pos.leg_type} {int(pos.strike)} {pos.option_type}"
            self.record_leg_pnl(
                model_id=pos.model_id,
                leg_name=leg_lbl,
                symbol=pos.symbol,
                strike=pos.strike,
                option_type=pos.option_type,
                leg_type=pos.leg_type,
                direction=dir_str,
                lots=pos.lots,
                lot_size=pos.lot_size,
                entry_price=pos.entry_price,
                current_price=pos.current_price,
                sl_price=pos.sl_price,
                pnl=pos.pnl,
                status=pos.status,
                timestamp=now_dt,
            )

        # 4. Periodic full-state synchronization to strategy_trades (every 3 seconds)
        if (now_t - self._last_trade_sync_time) >= 3.0:
            self._last_trade_sync_time = now_t
            today_str = now_dt.strftime("%Y-%m-%d")
            all_trades = getattr(engine, "active_positions", []) + getattr(engine, "closed_positions", [])
            trade_rows = []
            for pos in all_trades:
                dir_str = "BUY" if pos.is_buy else "SELL"
                trade_rows.append([
                    now_dt,
                    _parse_date(getattr(pos, "date", today_str)),
                    str(getattr(pos, "model_id", "")),
                    str(getattr(pos, "underlying", "NIFTY")),
                    _parse_date(getattr(pos, "expiry_date", today_str)),
                    str(getattr(pos, "symbol", "")),
                    float(getattr(pos, "strike", 0.0)),
                    str(getattr(pos, "option_type", "")),
                    str(getattr(pos, "leg_type", "")),
                    int(getattr(pos, "lots", 0)),
                    int(getattr(pos, "lot_size", 65)),
                    float(getattr(pos, "entry_price", 0.0)),
                    float(getattr(pos, "current_price", 0.0)),
                    float(getattr(pos, "exit_price", 0.0) or 0.0),
                    float(getattr(pos, "pnl", 0.0)),
                    str(getattr(pos, "status", "OPEN")),
                    dir_str,
                    float(getattr(pos, "spot_entry_price", 0.0)),
                    float(getattr(pos, "spot_sl_price", 0.0)),
                    str(getattr(pos, "broker_order_id", "")),
                    str(getattr(pos, "broker_status", ""))
                ])
            if trade_rows and self.client:
                try:
                    self.client.insert(
                        "strategy_trades",
                        trade_rows,
                        column_names=[
                            "timestamp", "date", "model_id", "underlying", "expiry", "symbol",
                            "strike", "option_type", "leg_type", "lots", "lot_size", "entry_price",
                            "current_price", "exit_price", "pnl", "status", "direction",
                            "spot_entry_price", "spot_sl_price", "broker_order_id", "broker_status"
                        ]
                    )
                except Exception as e:
                    logger.debug(f"Error updating strategy_trades snapshot: {e}")

        self._last_emit_time = now_t
        self._last_total_pnl["COMBINED"] = comb_tot
        self._last_total_pnl["STRATEGY_6"] = s6_tot
        self._last_total_pnl["OPTION_BUYING"] = ob_tot

    def sync_trade_to_clickhouse(self, pos: Any):
        """Asynchronously enqueues trade execution record for ClickHouse batch flush."""
        if not self.enabled:
            return
        try:
            now_dt = datetime.now()
            today_str = now_dt.strftime("%Y-%m-%d")
            dir_str = "BUY" if getattr(pos, "is_buy", False) else "SELL"
            row = [
                now_dt,
                _parse_date(getattr(pos, "date", today_str)),
                str(getattr(pos, "model_id", "")),
                str(getattr(pos, "underlying", "NIFTY")),
                _parse_date(getattr(pos, "expiry_date", today_str)),
                str(getattr(pos, "symbol", "")),
                float(getattr(pos, "strike", 0.0)),
                str(getattr(pos, "option_type", "")),
                str(getattr(pos, "leg_type", "")),
                int(getattr(pos, "lots", 0)),
                int(getattr(pos, "lot_size", 65)),
                float(getattr(pos, "entry_price", 0.0)),
                float(getattr(pos, "current_price", 0.0)),
                float(getattr(pos, "exit_price", 0.0) or 0.0),
                float(getattr(pos, "pnl", 0.0)),
                str(getattr(pos, "status", "OPEN")),
                dir_str,
                float(getattr(pos, "spot_entry_price", 0.0)),
                float(getattr(pos, "spot_sl_price", 0.0)),
                str(getattr(pos, "broker_order_id", "")),
                str(getattr(pos, "broker_status", ""))
            ]
            with self.lock:
                self.trade_buffer.append(row)
        except Exception as e:
            logger.warning(f"Error buffering trade execution: {e}")

    def _flush_loop(self):
        """Continuously flushes buffer in micro-batches to ClickHouse."""
        while self.running:
            time.sleep(self.flush_interval_sec)
            self.flush()

    def flush(self):
        """Flushes buffered records to ClickHouse sequentially from single worker thread."""
        if not self.enabled or not self.client:
            return

        batch: List[List[Any]] = []
        leg_batch: List[List[Any]] = []
        trade_batch: List[List[Any]] = []
        with self.lock:
            while self.buffer:
                batch.append(self.buffer.popleft())
            while self.leg_buffer:
                leg_batch.append(self.leg_buffer.popleft())
            while self.trade_buffer:
                trade_batch.append(self.trade_buffer.popleft())

        if batch:
            try:
                self.client.insert(
                    "strategy_tick_pnl",
                    batch,
                    column_names=[
                        "timestamp",
                        "model_id",
                        "realized_pnl",
                        "unrealized_pnl",
                        "total_pnl",
                        "total_lots",
                        "active_legs",
                        "spot_price",
                        "spot_twap",
                        "upper_band",
                        "lower_band",
                        "call_wall",
                        "put_wall",
                        "pcr",
                        "entry_premium",
                        "option_price",
                        "option_strike",
                        "option_type",
                        "signal_engine",
                    ],
                )
            except Exception as e:
                logger.warning(f"Error inserting batch of {len(batch)} rows into ClickHouse: {e}")

        if leg_batch:
            try:
                self.client.insert(
                    "strategy_leg_tick_pnl",
                    leg_batch,
                    column_names=[
                        "timestamp",
                        "model_id",
                        "leg_name",
                        "symbol",
                        "strike",
                        "option_type",
                        "leg_type",
                        "direction",
                        "lots",
                        "lot_size",
                        "entry_price",
                        "current_price",
                        "sl_price",
                        "pnl",
                        "status"
                    ]
                )
            except Exception as e:
                logger.warning(f"Error inserting leg batch of {len(leg_batch)} rows into ClickHouse: {e}")

        if trade_batch:
            try:
                self.client.insert(
                    "strategy_trades",
                    trade_batch,
                    column_names=[
                        "timestamp", "date", "model_id", "underlying", "expiry", "symbol",
                        "strike", "option_type", "leg_type", "lots", "lot_size", "entry_price",
                        "current_price", "exit_price", "pnl", "status", "direction",
                        "spot_entry_price", "spot_sl_price", "broker_order_id", "broker_status"
                    ]
                )
            except Exception as e:
                logger.warning(f"Error inserting trade batch of {len(trade_batch)} rows into ClickHouse: {e}")

    def close(self):
        """Shuts down background worker and flushes remaining buffer."""
        self.running = False
        if self.worker_thread and self.worker_thread.is_alive():
            self.worker_thread.join(timeout=2.0)
        self.flush()
