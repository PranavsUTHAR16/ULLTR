# forward_tester/data_client.py
import os
import sys
import time
from datetime import datetime, date
from typing import Dict, List, Optional, Any, Tuple

# Add parent directory to sys.path to import market_data_client
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from market_data_client import MarketDataClient

class ForwardTestDataClient:
    """
    Ultra-low latency, direct-access Python client for real-time market data
    and Greeks lookups over Redis memory hashes.
    """
    def __init__(self, raw_logger: Optional[Any] = None):
        self.client = MarketDataClient()
        self.raw_logger = raw_logger
        self._cached_expiries: Dict[str, Tuple[str, float]] = {}
        self._cached_chains: Dict[str, Tuple[dict, float]] = {}

    def get_spot_price(self, underlying: str) -> float:
        """Fetch spot price for NIFTY or SENSEX in <0.05ms."""
        px = self.client.get_spot_price(underlying)
        if self.raw_logger and px > 0:
            self.raw_logger.log(f"spot:{underlying}", "SPOT", {"price": px})
        return px

    def get_atm_strike(self, underlying: str) -> int:
        """Get current ATM strike for NIFTY or SENSEX."""
        return self.client.get_atm_strike(underlying)

    def get_front_expiry(self, underlying: str, as_of_date: Optional[str] = None) -> str:
        """
        Find the front weekly expiry date for the underlying 
        currently seeded in Redis (returns YYYY-MM-DD).
        """
        # Fast path: check explicit front expiry key in Redis (seeded by market replay or live feed)
        explicit_front = self.client.r.get(f"exp:{underlying.upper()}:front")
        if explicit_front:
            return explicit_front

        if not as_of_date and hasattr(self, "_cached_expiries") and underlying in self._cached_expiries:
            exp, expire_time = self._cached_expiries[underlying]
            if time.time() < expire_time:
                return exp

        # Fetch keys from Redis, ignoring :meta keys
        keys = self.client.r.keys(f"chain:{underlying.upper()}:*")
        if not keys:
            return ""

        # Filter out meta keys and sort only valid YYYY-MM-DD expiry dates
        expiries = []
        for k in keys:
            if ":meta" in k:
                continue
            suffix = k.split(":")[-1]
            if len(suffix) == 10 and suffix.count("-") == 2:
                expiries.append(suffix)
        expiries.sort()

        if not expiries:
            return ""

        today_str = as_of_date or date.today().strftime("%Y-%m-%d")
        best_exp = ""
        for exp in expiries:
            if exp >= today_str:
                best_exp = exp
                break
        if not best_exp and expiries:
            best_exp = expiries[0]

        if best_exp and not as_of_date:
            self._cached_expiries[underlying] = (best_exp, time.time() + 60.0)
        return best_exp


    def get_option_chain_quotes(self, underlying: str, expiry: str, count: int = 15) -> dict:
        """Get quotes around ATM strike for the given expiry."""
        return self.client.get_nearby_chain(underlying=underlying, expiry=expiry, count=count)

    def find_option_closest_to_premium(self, underlying: str, expiry: str, option_type: str, target_premium: float, max_premium: Optional[float] = None) -> Optional[dict]:
        """
        Scans the option chain for the expiry and returns the option
        whose LTP (or close if LTP is missing) is closest to the target premium.
        If max_premium is provided, prioritizes options with premium <= max_premium.
        """
        chain = self.get_option_chain_quotes(underlying, expiry, count=25)
        if "strikes" not in chain or not chain["strikes"]:
            return None
            
        candidates = []
        for strike, leg_pair in chain["strikes"].items():
            leg = leg_pair.get(option_type.upper())
            if not leg or "error" in leg or not isinstance(leg, dict):
                continue
                
            ltp = leg.get("ltp")
            if ltp is None or ltp == 0:
                ltp = leg.get("last_price")
            if (ltp is None or ltp == 0) and leg.get("bid") and leg.get("ask"):
                try:
                    b_val, a_val = float(leg.get("bid")), float(leg.get("ask"))
                    if b_val > 0 and a_val > 0:
                        ltp = (b_val + a_val) / 2.0
                    elif b_val > 0:
                        ltp = b_val
                    elif a_val > 0:
                        ltp = a_val
                except Exception:
                    pass
                
            if ltp is not None and ltp > 0:
                candidates.append({
                    "symbol": leg.get("symbol"),
                    "strike": float(strike),
                    "option_type": option_type.upper(),
                    "ltp": float(ltp),
                    "delta": leg.get("option_greeks", {}).get("delta", 0.0) if leg.get("option_greeks") else 0.0,
                    "theta": leg.get("option_greeks", {}).get("theta", 0.0) if leg.get("option_greeks") else 0.0,
                    "gamma": leg.get("option_greeks", {}).get("gamma", 0.0) if leg.get("option_greeks") else 0.0,
                })
                
        if not candidates:
            return None

        if max_premium is not None:
            under_max = [c for c in candidates if c["ltp"] <= max_premium]
            if under_max:
                # Closest to target_premium (or highest <= max_premium)
                return min(under_max, key=lambda c: abs(c["ltp"] - target_premium))

        return min(candidates, key=lambda c: abs(c["ltp"] - target_premium))

    def get_latest_candle(self, symbol: str, timeframe: str = "1m") -> Optional[Dict[str, float]]:
        """Fetches the most recent completed candle for the symbol from Redis."""
        try:
            z_key = f"md:candles:{symbol}:{timeframe}"
            recent_ts = self.client.r.zrange(z_key, -1, -1)
            if recent_ts:
                ts = recent_ts[0]
                c_data = self.client.r.hgetall(f"md:candle:{symbol}:{timeframe}:{ts}")
                if c_data:
                    return {
                        "timestamp": int(ts),
                        "open": float(c_data.get("open", 0.0)),
                        "high": float(c_data.get("high", 0.0)),
                        "low": float(c_data.get("low", 0.0)),
                        "close": float(c_data.get("close", 0.0)),
                        "volume": float(c_data.get("volume", 0.0)),
                    }
        except Exception:
            pass
        return None

    def get_gamma_walls_and_pcr(self, underlying: str, expiry: str) -> Dict[str, float]:
        """Calculates Call Wall (max CE OI), Put Wall (max PE OI), and PCR from option chain."""
        chain = self.get_option_chain_quotes(underlying, expiry, count=30)
        if "strikes" not in chain or not chain["strikes"]:
            return {"call_wall": 0.0, "put_wall": 0.0, "pcr": 1.0}
        
        max_ce_oi = -1.0
        max_pe_oi = -1.0
        call_wall = 0.0
        put_wall = 0.0
        total_ce_oi = 0.0
        total_pe_oi = 0.0

        for strike_str, pair in chain["strikes"].items():
            stk = float(strike_str)
            ce = pair.get("CE", {}) if isinstance(pair, dict) else {}
            pe = pair.get("PE", {}) if isinstance(pair, dict) else {}

            ce_oi = float(ce.get("oi") or 0.0)
            pe_oi = float(pe.get("oi") or 0.0)

            total_ce_oi += ce_oi
            total_pe_oi += pe_oi

            if ce_oi > max_ce_oi:
                max_ce_oi = ce_oi
                call_wall = stk

            if pe_oi > max_pe_oi:
                max_pe_oi = pe_oi
                put_wall = stk

        pcr = (total_pe_oi / total_ce_oi) if total_ce_oi > 0 else 1.0
        return {"call_wall": call_wall, "put_wall": put_wall, "pcr": pcr}

    def get_option_chain(self, underlying: str, expiry: str) -> dict:
        """Fetch full option chain dict from Redis (mapping strike -> {'CE': sym, 'PE': sym})."""
        try:
            chain_raw = self.client.r.hgetall(f"chain:{underlying.upper()}:{expiry}")
            if self.raw_logger and chain_raw:
                self.raw_logger.log(f"chain:{underlying.upper()}:{expiry}", "CHAIN", chain_raw)
            chain = {}
            for f, sym in chain_raw.items():
                stk, opt_type = f.split(":")
                stk_flt = float(stk)
                if stk_flt not in chain:
                    chain[stk_flt] = {}
                chain[stk_flt][opt_type] = sym
            return chain
        except Exception:
            return {}

    def get_option_ltp(self, symbol: str) -> float:
        """Fetch live LTP for an option symbol directly from Redis md:quote in <0.08ms."""
        try:
            keys_to_try = [symbol]
            if not symbol.startswith("NSE_FO|") and not symbol.startswith("BSE_FO|"):
                keys_to_try.extend([f"NSE_FO|{symbol}", f"BSE_FO|{symbol}"])
            for k in keys_to_try:
                vals = self.client.r.hmget(f"md:quote:{k}", ["ltp", "last_price", "bid", "ask"])
                # 1. Real live traded price
                for v in vals[:2]:
                    if v is not None:
                        flt_v = float(v)
                        if flt_v > 0:
                            if self.raw_logger:
                                self.raw_logger.log(f"md:quote:{k}", "QUOTE", {"ltp": flt_v})
                            return flt_v
                # 2. Midpoint fallback if ltp is momentarily missing/zero (NEVER yesterday's close)
                try:
                    bid_v = float(vals[2]) if vals[2] is not None else 0.0
                    ask_v = float(vals[3]) if vals[3] is not None else 0.0
                    if bid_v > 0 and ask_v > 0:
                        mid_px = (bid_v + ask_v) / 2.0
                        if self.raw_logger:
                            self.raw_logger.log(f"md:quote:{k}", "QUOTE", {"mid": mid_px, "bid": bid_v, "ask": ask_v})
                        return mid_px
                    elif bid_v > 0:
                        if self.raw_logger:
                            self.raw_logger.log(f"md:quote:{k}", "QUOTE", {"bid": bid_v})
                        return bid_v
                    elif ask_v > 0:
                        if self.raw_logger:
                            self.raw_logger.log(f"md:quote:{k}", "QUOTE", {"ask": ask_v})
                        return ask_v
                except Exception:
                    pass
        except Exception:
            pass
        return 0.0

    def get_option_quote(self, symbol: str) -> dict:
        """Fetches complete real-time option quote + Greeks directly from Redis Hash in <0.08ms."""
        try:
            raw = self.client.r.hgetall(f"md:quote:{symbol}")
            if raw:
                ltp = float(raw.get("ltp") or raw.get("last_price") or 0.0)
                if ltp <= 0.0:
                    bid = float(raw.get("bid", 0.0))
                    ask = float(raw.get("ask", 0.0))
                    if bid > 0 and ask > 0:
                        ltp = (bid + ask) / 2.0
                    elif bid > 0:
                        ltp = bid
                    elif ask > 0:
                        ltp = ask
                return {
                    "symbol": symbol,
                    "ltp": ltp,
                    "close": float(raw.get("close", 0.0)),
                    "oi": float(raw.get("oi", 0.0)),
                    "volume": float(raw.get("volume", 0.0)),
                    "delta": float(raw.get("delta", 0.0)),
                    "theta": float(raw.get("theta", 0.0)),
                    "gamma": float(raw.get("gamma", 0.0)),
                    "vega": float(raw.get("vega", 0.0)),
                    "iv": float(raw.get("iv", 0.0)),
                }
        except Exception:
            pass
        return {}

    def get_option_quotes_batch(self, symbols: List[str]) -> Dict[str, dict]:
        """Pipelined batch fetch of multiple option quotes and Greeks in a single roundtrip (<0.5ms)."""
        if not symbols:
            return {}
        try:
            pipe = self.client.r.pipeline(transaction=False)
            for s in symbols:
                pipe.hgetall(f"md:quote:{s}")
            results = pipe.execute()

            batch = {}
            for s, raw in zip(symbols, results):
                if raw:
                    ltp = float(raw.get("ltp") or raw.get("last_price") or 0.0)
                    if ltp <= 0.0:
                        bid = float(raw.get("bid", 0.0))
                        ask = float(raw.get("ask", 0.0))
                        if bid > 0 and ask > 0:
                            ltp = (bid + ask) / 2.0
                        elif bid > 0:
                            ltp = bid
                        elif ask > 0:
                            ltp = ask
                    batch[s] = {
                        "symbol": s,
                        "ltp": ltp,
                        "close": float(raw.get("close", 0.0)),
                        "oi": float(raw.get("oi", 0.0)),
                        "volume": float(raw.get("volume", 0.0)),
                        "delta": float(raw.get("delta", 0.0)),
                        "theta": float(raw.get("theta", 0.0)),
                        "gamma": float(raw.get("gamma", 0.0)),
                        "vega": float(raw.get("vega", 0.0)),
                        "iv": float(raw.get("iv", 0.0)),
                    }
            return batch
        except Exception:
            return {}
