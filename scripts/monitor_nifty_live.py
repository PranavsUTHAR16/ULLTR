#!/usr/bin/env python3
"""
===============================================================================
NIFTY ULTRA-LOW LATENCY STREAMING TICKER (MINIMAL ROW-BY-ROW)
===============================================================================
Streams clean, borderless rows in real-time as updates arrive from Redis for:
  - NIFTY SPOT
  - NIFTY FRONT FUTURES (LTP, Spread vs Spot, Top Bid/Ask)
  - FRONT EXPIRY OPTIONS (ATM +/- 4 Strikes, CE & PE)

Controls:
  Press 'q' or Ctrl+C to quit.
===============================================================================
"""

import sys
import os
import time
import select
import tty
import termios
from datetime import datetime
import redis

# ANSI Colors
RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
RED = "\033[31m"
GREEN = "\033[32m"
YELLOW = "\033[33m"
CYAN = "\033[36m"
WHITE = "\033[37m"
MAGENTA = "\033[35m"

def fmt_qty(val):
    try:
        v = float(val)
        if v >= 1e7:
            return f"{v/1e7:.2f}Cr"
        if v >= 1e5:
            return f"{v/1e5:.1f}L"
        if v >= 1e3:
            return f"{v/1e3:.1f}k"
        if v == 0:
            return "-"
        return f"{int(v)}"
    except Exception:
        return "-"

def color_chg(val, text):
    try:
        f = float(val)
        if f > 0:
            return f"{GREEN}{text}{RESET}"
        elif f < 0:
            return f"{RED}{text}{RESET}"
        return f"{WHITE}{text}{RESET}"
    except Exception:
        return text

class NiftyMinimalTicker:
    def __init__(self):
        sock_path = "/Users/prana/Desktop/open_source/web/redis.sock"
        if os.path.exists(sock_path):
            self.r = redis.Redis(unix_socket_path=sock_path, decode_responses=True)
        else:
            self.r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)

        self.old_settings = None
        self.last_states = {}
        self.last_ltps = {}
        self.last_spot_ltp = 0.0
        self.current_atm = 0

    def setup_terminal(self):
        if sys.stdin.isatty():
            self.old_settings = termios.tcgetattr(sys.stdin)
            tty.setcbreak(sys.stdin.fileno())

    def restore_terminal(self):
        if self.old_settings and sys.stdin.isatty():
            try:
                termios.tcsetattr(sys.stdin, termios.TCSADRAIN, self.old_settings)
            except Exception:
                pass
        sys.stdout.write(RESET + "\n")
        sys.stdout.flush()

    def check_quit(self):
        if not sys.stdin.isatty():
            return False
        dr, _, _ = select.select([sys.stdin], [], [], 0)
        if dr:
            ch = sys.stdin.read(1)
            if ch in ['q', 'Q', '\x03']:
                return True
        return False

    def resolve_instruments(self):
        spot_sym = self.r.get("spot:NIFTY") or "NSE_INDEX|Nifty 50"
        fut_sym = self.r.get("fut:NIFTY:front") or "NSE_FO|48704"
        exp = self.r.get("exp:NIFTY:front") or ""
        chain = self.r.hgetall(f"chain:NIFTY:{exp}") if exp else {}

        raw_spot = self.r.hget(f"md:quote:{spot_sym}", "ltp")
        try:
            spot_px = float(raw_spot) if raw_spot else 22900.0
        except Exception:
            spot_px = 22900.0

        self.last_spot_ltp = spot_px
        atm = int(round(spot_px / 50.0) * 50)
        self.current_atm = atm

        tracked = {
            spot_sym: {"label": "NIFTY SPOT", "type": "SPOT"},
            fut_sym:  {"label": "NIFTY FUT",  "type": "FUT"}
        }

        for i in range(-4, 5):
            k = atm + i * 50
            is_atm = (k == atm)
            ce_label = f"{k} CE ATM" if is_atm else f"{k} CE"
            pe_label = f"{k} PE ATM" if is_atm else f"{k} PE"

            ce_sym = chain.get(f"{k}:CE")
            if ce_sym:
                tracked[ce_sym] = {"label": ce_label, "type": "CE", "strike": k, "is_atm": is_atm}
            pe_sym = chain.get(f"{k}:PE")
            if pe_sym:
                tracked[pe_sym] = {"label": pe_label, "type": "PE", "strike": k, "is_atm": is_atm}

        return tracked, exp, atm

    def run(self):
        self.setup_terminal()
        try:
            tracked, exp, atm = self.resolve_instruments()

            sys.stdout.write(f"\n{BOLD}{CYAN}⚡ NIFTY STREAMING TICKER ACTIVE (VM Localhost){RESET}\n")
            sys.stdout.write(f"{DIM}Tracking: SPOT, FUT, and Front Expiry [{exp}] ATM +/- 4 Strikes ({atm-200} to {atm+200}){RESET}\n")
            sys.stdout.write(f"{DIM}Press 'q' or Ctrl+C to quit.{RESET}\n\n")
            sys.stdout.flush()

            last_atm_check = time.time()

            while True:
                if self.check_quit():
                    break

                now = time.time()
                # Check for ATM strike shift every 2 seconds
                if now - last_atm_check > 2.0:
                    last_atm_check = now
                    raw_spot = self.r.hget("md:quote:NSE_INDEX|Nifty 50", "ltp")
                    try:
                        spot_f = float(raw_spot) if raw_spot else self.last_spot_ltp
                    except Exception:
                        spot_f = self.last_spot_ltp

                    new_atm = int(round(spot_f / 50.0) * 50)
                    if new_atm != self.current_atm and new_atm > 0:
                        sys.stdout.write(f"\n{BOLD}{MAGENTA}>>> 🔄 ATM Shifted: {self.current_atm} ➔ {new_atm} (Now tracking {new_atm-200} to {new_atm+200}) <<<{RESET}\n\n")
                        sys.stdout.flush()
                        tracked, exp, atm = self.resolve_instruments()
                        self.last_states.clear()

                # Pipelined batch read of all quotes
                sym_list = list(tracked.keys())
                pipe = self.r.pipeline()
                for s in sym_list:
                    pipe.hmget(f"md:quote:{s}", "ltp", "bid", "bid_qty", "ask", "ask_qty", "volume", "close")
                res = pipe.execute()

                ts_str = datetime.now().strftime("%H:%M:%S.%f")[:-3]

                for s, data in zip(sym_list, res):
                    ltp_raw, bid_raw, bqty_raw, ask_raw, aqty_raw, vol_raw, close_raw = data

                    if not ltp_raw:
                        continue

                    state = (ltp_raw, bid_raw, ask_raw, vol_raw)
                    prev_state = self.last_states.get(s)

                    # Only emit a row if this specific instrument received an update
                    if prev_state is not None and prev_state != state:
                        meta = tracked[s]
                        label = meta["label"]
                        itype = meta["type"]

                        try:
                            ltp = float(ltp_raw)
                        except Exception:
                            ltp = 0.0

                        try:
                            close = float(close_raw) if close_raw else 0.0
                        except Exception:
                            close = 0.0

                        chg_pts = ltp - close if close > 0 else 0.0
                        chg_pct = (chg_pts / close * 100.0) if close > 0 else 0.0

                        # Color LTP based on tick direction (up/down)
                        prev_ltp = self.last_ltps.get(s, ltp)
                        if ltp > prev_ltp:
                            ltp_str = f"{BOLD}{GREEN}{ltp:,.2f}{RESET}"
                        elif ltp < prev_ltp:
                            ltp_str = f"{BOLD}{RED}{ltp:,.2f}{RESET}"
                        else:
                            ltp_str = f"{WHITE}{ltp:,.2f}{RESET}"
                        self.last_ltps[s] = ltp

                        # Format label with highlights
                        if itype == "SPOT":
                            self.last_spot_ltp = ltp
                            tag = f"{BOLD}{CYAN}{label:<13}{RESET}"
                            chg_str = f"({chg_pts:+,.2f} / {chg_pct:+.2f}%)"
                            line = f"{DIM}{ts_str}{RESET} │ {tag} │ LTP: {ltp_str} {color_chg(chg_pts, chg_str)}"
                        elif itype == "FUT":
                            spread = ltp - self.last_spot_ltp if self.last_spot_ltp > 0 else 0.0
                            sp_type = "Prem" if spread >= 0 else "Disc"
                            tag = f"{BOLD}{YELLOW}{label:<13}{RESET}"
                            spread_str = f"Spread: {spread:+.2f} {sp_type}"
                            bid = float(bid_raw) if bid_raw else 0.0
                            bqty = fmt_qty(bqty_raw)
                            ask = float(ask_raw) if ask_raw else 0.0
                            aqty = fmt_qty(aqty_raw)
                            line = (
                                f"{DIM}{ts_str}{RESET} │ {tag} │ LTP: {ltp_str} {color_chg(chg_pts, f'({chg_pts:+,.2f})')} "
                                f"│ {color_chg(spread, spread_str)} │ Bid: {GREEN}{bid:,.2f} x {bqty}{RESET} │ Ask: {RED}{ask:,.2f} x {aqty}{RESET}"
                            )
                        else:
                            # Option leg
                            is_atm = meta.get("is_atm", False)
                            tag = f"{BOLD}{YELLOW}{label:<13}{RESET}" if is_atm else f"{WHITE}{label:<13}{RESET}"
                            bid = float(bid_raw) if bid_raw else 0.0
                            bqty = fmt_qty(bqty_raw)
                            ask = float(ask_raw) if ask_raw else 0.0
                            aqty = fmt_qty(aqty_raw)
                            vol_str = fmt_qty(vol_raw)
                            line = (
                                f"{DIM}{ts_str}{RESET} │ {tag} │ LTP: {ltp_str} {color_chg(chg_pts, f'({chg_pts:+,.2f})')} "
                                f"│ Bid: {GREEN}{bid:,.2f} x {bqty}{RESET} │ Ask: {RED}{ask:,.2f} x {aqty}{RESET} │ Vol: {vol_str}"
                            )

                        sys.stdout.write(line + "\n")
                        sys.stdout.flush()

                    self.last_states[s] = state

                time.sleep(0.03)

        except KeyboardInterrupt:
            pass
        finally:
            self.restore_terminal()

if __name__ == '__main__':
    ticker = NiftyMinimalTicker()
    ticker.run()
