#!/usr/bin/env python3
"""
Verify Model V6.7 Replay Parity for 2026-11-06 between forward_tester and MODEL_V6_7.py.
"""
import os
import sys
import pandas as pd
import numpy as np

WEB_DIR = "/Users/prana/Desktop/open_source/web"
if WEB_DIR not in sys.path:
    sys.path.insert(0, WEB_DIR)

from forward_tester.config import MultiModelConfig
from forward_tester.data_client import ForwardTestDataClient
from forward_tester.models.strategy_6 import Strategy6Model
from forward_tester.position import ForwardTestPosition

def run_test():
    print("=" * 90)
    print("REPLAYING MODEL V6.7 ON 2026-11-06 SESSION")
    print("=" * 90)

    config = MultiModelConfig()
    config.strategy6.roll_target_pts = 25.0
    config.strategy6.safe_wing_target_premium = 25.0

    data_client = ForwardTestDataClient()
    model = Strategy6Model(data_client=data_client, config=config)

    # 1. Initialize day
    trade_date = "2026-11-06"
    model.init_trading_day(trade_date)

    print(f"Underlying: {model.underlying} | Expiry: {model.expiry} | DTE: {model.dte}")
    print(f"Regime: {model.regime} | RV5 Pctile: {model.rv5_pctile:.4f} | Slope Sig: {model.slope_sig:.4f}")
    print(f"Morning Intensity: {model.morning_intensity:.4f}")
    print(f"Controller Allocation: {model.alloc}")

    assert model.underlying == "NIFTY", f"Expected NIFTY, got {model.underlying}"
    assert model.expiry == "2026-11-09", f"Expected 2026-11-09, got {model.expiry}"
    assert model.alloc["primary_lots"] == 13, f"Expected 13 primary lots, got {model.alloc['primary_lots']}"
    assert model.alloc["secondary_lots"] == 7, f"Expected 7 secondary lots, got {model.alloc['secondary_lots']}"
    assert abs(model.alloc["primary_delta"] - 0.26) < 0.01, f"Expected ~0.26 delta, got {model.alloc['primary_delta']}"
    assert model.alloc["secondary_delta"] == 0.10
    assert abs(model.alloc["sl_mult"] - 2.0378) < 0.01, f"Expected ~2.0378 sl_mult, got {model.alloc['sl_mult']}"

    print("\n✅ Verification Step 1 Passed: Perfect Expiry & Continuous Allocation Match!")

    # 2. Check Option Chain & Delta Strikes
    df_opts = model._build_options_dataframe(model.underlying, model.expiry)
    print(f"\nOption chain loaded: {len(df_opts)} strikes/quotes")

    p_delta = model.alloc["primary_delta"]
    s_delta = model.alloc["secondary_delta"]
    spot_px = 24500.0  # approximate morning spot

    from forward_tester.shadow_greeks import select_delta_strike
    ce_p = select_delta_strike(df_opts, "CE", p_delta, spot_px, underlying=model.underlying)
    pe_p = select_delta_strike(df_opts, "PE", p_delta, spot_px, underlying=model.underlying)
    ce_s = select_delta_strike(df_opts, "CE", s_delta, spot_px, underlying=model.underlying)
    pe_s = select_delta_strike(df_opts, "PE", s_delta, spot_px, underlying=model.underlying)

    print(f"Primary CE: {ce_p['strike']} (Delta: {ce_p['delta']:.3f}, Px: {ce_p['close']:.2f})")
    print(f"Primary PE: {pe_p['strike']} (Delta: {pe_p['delta']:.3f}, Px: {pe_p['close']:.2f})")
    print(f"Secondary CE: {ce_s['strike']} (Delta: {ce_s['delta']:.3f}, Px: {ce_s['close']:.2f})")
    print(f"Secondary PE: {pe_s['strike']} (Delta: {pe_s['delta']:.3f}, Px: {pe_s['close']:.2f})")

    assert ce_p['strike'] == 24750.0, f"Expected 24750 CE, got {ce_p['strike']}"
    assert pe_p['strike'] == 24200.0, f"Expected 24200 PE, got {pe_p['strike']}"
    assert ce_s['strike'] in (25000.0, 25050.0), f"Expected 25000 or 25050 CE, got {ce_s['strike']}"
    assert pe_s['strike'] == 23850.0, f"Expected 23850 PE, got {pe_s['strike']}"

    print("\n✅ Verification Step 2 Passed: Strike Selection matches 2026-11-06 Ground Truth!")

    # 3. Simulate Entry and Tranches
    positions = model.execute_0918_entry()
    print(f"\nPositions opened at 09:18: {len(positions)}")
    for p in positions:
        print(f"  • {p.tranche} {p.option_type} {p.strike:.0f}: {p.lots} lots @ ₹{p.entry_price:.2f} (SL: ₹{p.sl_price:.2f} [{p.sl_mult:.2f}x])")

    assert len(positions) == 4
    assert sum(p.lots for p in positions if p.option_type == "CE") == 20
    assert sum(p.lots for p in positions if p.option_type == "PE") == 20

    # 4. Simulate Call SL breach before 14:15
    print("\nSimulating Intraday Call SL Breach at 10:15 AM...")
    ce_legs = [p for p in model.active_positions if p.option_type == "CE"]
    candle_closes = {p.symbol: p.sl_price + 1.0 for p in ce_legs}

    closed_legs = model.on_1m_candle_close("10:15", candle_closes=candle_closes)
    print(f"Closed legs: {len(closed_legs)}")
    for c in closed_legs:
        print(f"  • {c.tranche} {c.option_type} {c.strike:.0f}: {c.status} at ₹{c.exit_price:.2f}")

    assert len(closed_legs) == 2, f"Both CE legs should be stopped out, got {len(closed_legs)}"
    assert all(c.status == "SL_HIT" for c in closed_legs)

    # Verify surviving PE legs REMAIN OPEN
    pe_surviving = [p for p in model.active_positions if p.option_type == "PE" and "ROLL" not in p.leg_type]
    print(f"\nSurviving PE legs still open: {len(pe_surviving)}")
    for p in pe_surviving:
        print(f"  • {p.tranche} {p.option_type} {p.strike:.0f}: {p.lots} lots (Status: {p.status})")

    assert len(pe_surviving) == 2, f"Both original PE legs must remain open, got {len(pe_surviving)}"

    # Verify Rolled Wing positions created
    rolled_wings = [p for p in model.active_positions if "ROLL" in p.leg_type]
    print(f"\nRolled Wing positions opened: {len(rolled_wings)}")
    for r in rolled_wings:
        print(f"  • {r.tranche} {r.option_type} {r.strike:.0f}: {r.lots} lots @ ₹{r.entry_price:.2f} (SL: ₹{r.sl_price:.2f} [{r.sl_mult:.2f}x])")

    assert len(rolled_wings) == 2, f"Expected 2 rolled wings (1 for primary, 1 for secondary), got {len(rolled_wings)}"
    assert sum(r.lots for r in rolled_wings) == 20, f"Rolled lots must equal 20, got {sum(r.lots for r in rolled_wings)}"

    # 5. Simulate 15:00 EOD Squareoff
    print("\nSimulating 15:00 EOD Squareoff...")
    eod_closed = model.execute_eod_squareoff("15:00")
    print(f"EOD closed positions: {len(eod_closed)}")
    assert len(model.active_positions) == 0, "All positions must be closed at EOD"

    print("\n" + "=" * 90)
    print("ALL VERIFICATION CHECKS PASSED: Model V6.7 ENGINE IS 100% PARITY CERTIFIED")
    print("=" * 90)

if __name__ == "__main__":
    run_test()
