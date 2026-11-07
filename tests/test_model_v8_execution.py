# tests/test_model_v8_execution.py
"""
Unit and integration tests for Model V8 Barbell Portfolio Execution:
1. Strict Candle Close Execution: intra-candle tick spikes never trigger SL/TGT in position.py.
2. Model V6.6 Strategy 6: Safe Wing Harvesting (+12 pt roll before 14:15) with 1.75x reversal SL.
3. Option Buying: 5-factor dynamic risk sizing (2 to 20 lots) and 5m candle close exits.
4. MultiModelEngine: Model 07 retired, Option Buying active, 1m/5m candle dispatch.
"""

import pytest
import numpy as np
from datetime import datetime
from unittest.mock import MagicMock, patch

from forward_tester.position import ForwardTestPosition
from forward_tester.config import MultiModelConfig, Strategy6Config, OptionBuyingConfig
from forward_tester.models.strategy_6 import Strategy6Model
from forward_tester.models.option_buying import OptionBuyingModel, compute_dynamic_lots
from forward_tester.engine import MultiModelEngine


def test_strict_candle_close_execution():
    """Verify intra-candle tick spikes do NOT trigger SL, but confirmed candle close DOES."""
    pos = ForwardTestPosition(
        model_id="STRATEGY_6",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV24000CE",
        strike=24000.0,
        option_type="CE",
        leg_type="PRIMARY",
        target_delta=0.25,
        entry_price=100.0,
        current_price=100.0,
        lots=10,
        lot_size=65,
        sl_mult=2.0,
        sl_price=200.0,  # SL at 200.0 for short position
        status="OPEN"
    )

    # 1. Intra-candle tick spike to 250.0 (above SL)
    triggered, reason = pos.update_price(250.0)
    assert not triggered, "Tick update should NEVER trigger SL"
    assert pos.status == "OPEN", "Position must remain OPEN during tick update"
    assert pos.current_price == 250.0, "Live current price must update for MTM"
    assert pos.pnl == (100.0 - 250.0) * 650, "Unrealized MTM must reflect tick price"

    # 2. Tick returns below SL to 180.0
    triggered, reason = pos.update_price(180.0)
    assert not triggered
    assert pos.status == "OPEN"

    # 3. Candle close at 195.0 (below SL)
    triggered, reason = pos.check_candle_close(195.0, "09:30")
    assert not triggered
    assert pos.status == "OPEN"

    # 4. Confirmed candle close at 205.0 (breaching SL)
    triggered, reason = pos.check_candle_close(205.0, "09:31")
    assert triggered
    assert reason == "SL_HIT"
    assert pos.status == "SL_HIT"
    assert pos.exit_price == 205.0
    assert pos.exit_time == "09:31"
    assert pos.pnl == (100.0 - 205.0) * 650


def test_option_buying_dynamic_risk_sizing():
    """Verify 5-factor scoring correctly scales lots between 2 and 20 lots."""
    # Max conviction case: Breakout (7) + PE (4) + <=10:30 (4) + Trade 1 (3) + >=145 (2) = 20
    lots_max = compute_dynamic_lots(
        engine_type="BREAKOUT",
        opt_type="PE",
        entry_time_str="09:35",
        day_trade_num=1,
        entry_premium=150.0
    )
    assert lots_max == 20

    # Intermediate case: Breakout (7) + CE (2) + 11:00 (2) + Trade 1 (3) + 140 (1) = 15
    lots_mid = compute_dynamic_lots(
        engine_type="BREAKOUT",
        opt_type="CE",
        entry_time_str="11:00",
        day_trade_num=1,
        entry_premium=140.0
    )
    assert lots_mid == 15

    # Low conviction case: GWALL_MR (2) + CE (2) + 12:30 (0) + Trade 2 (0) + 110 (0) = 4
    lots_low = compute_dynamic_lots(
        engine_type="GWALL_MR",
        opt_type="CE",
        entry_time_str="12:30",
        day_trade_num=2,
        entry_premium=110.0
    )
    assert lots_low == 4

    # Floor clipping test
    lots_clipped = compute_dynamic_lots(
        engine_type="GWALL_MR",
        opt_type="CE",
        entry_time_str="13:00",
        day_trade_num=2,
        entry_premium=100.0,
        min_lots=5
    )
    assert lots_clipped == 5


def test_model_v6_6_safe_wing_harvesting():
    """Verify Model V6.6 rolls surviving wing to ~12 pt strike with 1.75x SL on single breach before 14:15."""
    mock_client = MagicMock()
    mock_client.find_option_closest_to_premium.return_value = {
        "symbol": "NIFTY26NOV23500PE",
        "strike": 23500.0,
        "option_type": "PE",
        "ltp": 12.20,
        "delta": 0.05
    }

    config = Strategy6Config()
    model = Strategy6Model(data_client=mock_client, config=config)
    model.underlying = "NIFTY"
    model.expiry = "2026-11-05"

    # Seed open CE and PE positions
    ce_pos = ForwardTestPosition(
        model_id="STRATEGY_6",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV24200CE",
        strike=24200.0,
        option_type="CE",
        leg_type="PRIMARY",
        target_delta=0.25,
        entry_price=80.0,
        current_price=80.0,
        lots=10,
        lot_size=65,
        sl_mult=2.0,
        sl_price=160.0,
        status="OPEN"
    )
    pe_pos = ForwardTestPosition(
        model_id="STRATEGY_6",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV23800PE",
        strike=23800.0,
        option_type="PE",
        leg_type="PRIMARY",
        target_delta=0.25,
        entry_price=75.0,
        current_price=30.0,  # Decayed nicely
        lots=10,
        lot_size=65,
        sl_mult=2.0,
        sl_price=150.0,
        status="OPEN"
    )
    model.active_positions = [ce_pos, pe_pos]

    # Candle close at 10:15: CE breaches SL at 165.0, PE is at 30.0
    candle_closes = {
        "NIFTY26NOV24200CE": 165.0,
        "NIFTY26NOV23800PE": 30.0
    }

    closed = model.on_1m_candle_close("10:15", candle_closes=candle_closes)

    # CE stopped out, PE remains open to capture theta decay to EOD
    assert len(closed) == 1
    assert ce_pos.status == "SL_HIT"
    assert pe_pos.status == "OPEN"
    assert pe_pos in model.active_positions

    # Rolled wing created alongside surviving PE leg
    assert len(model.active_positions) == 2
    rolled_wing = [p for p in model.active_positions if "ROLL" in p.leg_type][0]
    assert rolled_wing.option_type == "PE"
    assert rolled_wing.strike == 23500.0
    assert rolled_wing.entry_price == 12.20
    assert rolled_wing.sl_mult == 1.75
    assert rolled_wing.sl_price == pytest.approx(12.20 * 1.75)
    assert model.safe_wing_rolled is True


def test_option_buying_5m_candle_close_exits():
    """Verify Option Buying positions exit strictly on 5m candle close (TWAP cross or 15:00)."""
    mock_client = MagicMock()
    mock_client.get_option_ltp.return_value = 180.0

    config = OptionBuyingConfig()
    model = OptionBuyingModel(data_client=mock_client, config=config)
    model.current_spot_twap = 24000.0

    # Seed an open Long CE position
    pos = ForwardTestPosition(
        model_id="OPTION_BUYING",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV24100CE",
        strike=24100.0,
        option_type="CE",
        leg_type="BREAKOUT_BUY",
        target_delta=0.35,
        entry_price=145.0,
        current_price=145.0,
        lots=10,
        lot_size=65,
        sl_mult=0.0,
        sl_price=0.0,
        status="OPEN",
        direction="BUY"
    )
    model.active_positions = [pos]

    # 1. 5m bar with close above TWAP (24050 > 24000) -> Hold
    model.on_5m_candle_close("10:30", {"open": 24020, "high": 24060, "low": 24010, "close": 24050})
    assert len(model.active_positions) == 1
    assert model.active_positions[0].status == "OPEN"

    # 2. 5m bar with close below TWAP (23980 < 24000) -> TWAP Cross Exit
    model.on_5m_candle_close("10:35", {"open": 24050, "high": 24055, "low": 23975, "close": 23980})
    assert len(model.active_positions) == 0
    assert len(model.closed_positions) == 1
    assert model.closed_positions[0].status == "TWAP_CROSS"
    assert model.closed_positions[0].exit_price == 180.0
    assert model.closed_positions[0].pnl == (180.0 - 145.0) * 650


def test_multi_model_engine_barbell_portfolio():
    """Verify MultiModelEngine defaults to pure Model V6.6 (Model 07 retired and Option Buying discontinued)."""
    config = MultiModelConfig()
    assert config.model_07.enabled is False, "Model 07 must be disabled"
    assert config.option_buying.enabled is False, "Option Buying must be discontinued per user specification"

    engine = MultiModelEngine(config=config, dry_run=True)
    assert engine.model07 is None, "Model 07 should be decommissioned"
    assert engine.strategy6 is not None, "Strategy 6 must be active"
    assert engine.option_buying is None, "Option Buying must be None when discontinued"

    # Test PnL calculation routing
    s6_real, s6_unreal, s6_tot = engine.calculate_model_pnl("STRATEGY_6")
    ob_real, ob_unreal, ob_tot = engine.calculate_model_pnl("OPTION_BUYING")
    m7_real, m7_unreal, m7_tot = engine.calculate_model_pnl("MODEL_07")

    assert m7_tot == 0.0, "Retired Model 07 PnL must be 0"
    assert ob_tot == 0.0, "Discontinued Option Buying PnL must be 0"


def test_order_pressed_to_broker_on_insufficient_margin():
    """Verify that orders are sent to Upstox broker gateway even when account has zero margin."""
    mock_gw = MagicMock()
    # Simulate Upstox margin rejection response
    mock_gw.place_order_v3.return_value = {
        "is_success": False,
        "is_margin_error": True,
        "status_code": 400,
        "error_msg": "Insufficient margin available: Required 1500000.00, Available 0.00",
        "order_ids": []
    }

    engine = MultiModelEngine(dry_run=False, broker_gateway=mock_gw)
    engine.log_trade_execution = MagicMock()
    engine._send_telegram = MagicMock()
    engine.send_telegram_sl_broadcast = MagicMock()
    dummy_pos = ForwardTestPosition(
        model_id="STRATEGY_6",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NSE_FO|68407",
        strike=25000.0,
        option_type="CE",
        leg_type="PRIMARY",
        target_delta=0.25,
        entry_price=120.0,
        current_price=120.0,
        lots=15,
        lot_size=65,
        sl_mult=2.0,
        sl_price=240.0,
        status="OPEN"
    )
    engine.strategy6.execute_0918_entry = MagicMock(return_value=[dummy_pos])
    engine.strategy6.active_positions = [dummy_pos]

    # Execute 09:18 entry
    engine.execute_0918_dual_model_entry()

    # 1. Assert order was actively sent to the broker gateway at entry time
    mock_gw.place_order_v3.assert_called_once_with(
        instrument_token="NSE_FO|68407",
        quantity=975,
        transaction_type="SELL",
        product="I",
        order_type="MARKET",
        price=0.0,
        tag="MODEL_V6_6"
    )

    # 2. Assert forward testing position is NOT aborted and remains OPEN
    assert dummy_pos.status == "OPEN"
    assert dummy_pos.broker_status == "MARGIN_REJECTED"
    assert len(engine.active_positions) == 1


def test_candle_close_exit_orders_pressed_to_broker():
    """Verify that candle close exits and EOD squareoffs send exit orders to broker."""
    mock_gw = MagicMock()
    mock_gw.place_order_v3.return_value = {
        "is_success": True,
        "is_margin_error": False,
        "status_code": 200,
        "order_ids": ["ORD_EXIT_101"],
        "primary_order_id": "ORD_EXIT_101"
    }

    engine = MultiModelEngine(dry_run=False, broker_gateway=mock_gw)
    engine.log_trade_execution = MagicMock()
    engine._send_telegram = MagicMock()
    engine.send_telegram_sl_broadcast = MagicMock()
    dummy_pos = ForwardTestPosition(
        model_id="STRATEGY_6",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NSE_FO|68407",
        strike=25000.0,
        option_type="CE",
        leg_type="PRIMARY",
        target_delta=0.25,
        entry_price=120.0,
        current_price=250.0,
        lots=10,
        lot_size=65,
        sl_mult=2.0,
        sl_price=240.0,
        status="OPEN"
    )
    engine.strategy6.active_positions = [dummy_pos]

    # Candle close breaches SL -> triggers exit
    engine.on_1m_candle_close("09:25", candle_closes={"NSE_FO|68407": 255.0})

    # Assert closing order was sent to broker
    mock_gw.place_order_v3.assert_called_once_with(
        instrument_token="NSE_FO|68407",
        quantity=650,
        transaction_type="BUY",
        product="I",
        order_type="MARKET",
        price=0.0,
        tag="MODEL_V6_6_EXIT"
    )
    assert dummy_pos.status == "SL_HIT"
    assert dummy_pos.broker_status == "FILLED"


def test_auth_kick_delay_and_deduplication():
    """Verify that a second auth kick waits and detects fresh token without triggering duplicate OTP."""
    import login.auth as auth_module

    with patch.object(auth_module, "verify_token_api") as mock_verify, \
         patch.object(auth_module, "sync_playwright") as mock_playwright:

        mock_verify.side_effect = lambda tok, timeout=3.0: tok == "fresh_token_123"

        # Case 1: Fresh token exists -> Playwright is bypassed
        with patch.object(auth_module, "get_existing_token", return_value="fresh_token_123"), \
             patch.object(auth_module, "save_token_to_all_paths"):
            res = auth_module.main()
            assert res == "fresh_token_123"
            mock_playwright.assert_not_called()

        # Case 2: Concurrency Kick 2 -> Lock held by Kick 1, wait detects fresh token from Kick 1
        with patch.object(auth_module, "get_existing_token") as mock_get_token, \
             patch.object(auth_module, "save_token_to_all_paths"):
            mock_get_token.side_effect = ["stale_token", "stale_token", "fresh_token_123"]

            mock_fcntl_flock = MagicMock(side_effect=[BlockingIOError("Lock held by Kick 1"), None])
            with patch("fcntl.flock", mock_fcntl_flock), \
                 patch("time.sleep", return_value=None):
                res2 = auth_module.main()
                assert res2 == "fresh_token_123"
                # Playwright is strictly NOT called by Kick 2
                mock_playwright.assert_not_called()


def test_micro_regime_threshold_parity():
    """Verify that Strategy 6 uses calibrated P33=1.61 and P67=2.35 matching Model 06 / V8 backtest."""
    from forward_tester.core.strategy_6_core import classify_micro_regime

    # Case 1: Nov 2 market condition (RV5 = 1.5838, Slope = -0.0423)
    # Must classify as Low-Falling (not High-Falling)
    regime = classify_micro_regime(rv5=1.5838, slope=-0.0423)
    assert regime == ("Low", "Falling"), f"Expected ('Low', 'Falling'), got {regime}"

    # Case 2: Medium volatility (RV5 = 1.95, Slope = 0.05)
    regime_med = classify_micro_regime(rv5=1.95, slope=0.05)
    assert regime_med == ("Medium", "Rising")

    # Case 3: High volatility (RV5 = 2.50, Slope = -0.02)
    regime_high = classify_micro_regime(rv5=2.50, slope=-0.02)
    assert regime_high == ("High", "Falling")


def test_option_buying_mean_reversion_exit_distinction():
    """Verify that GWALL_MR exits on TWAP_REVERSION and Wall Breach SL, NOT prematurely on TWAP_CROSS."""
    mock_client = MagicMock()
    mock_client.get_option_ltp.return_value = 135.0

    ob_config = OptionBuyingConfig()
    model = OptionBuyingModel(data_client=mock_client, config=ob_config)
    model.current_spot_twap = 23300.0  # Spot TWAP is 23300.0

    # 1. Setup a Mean Reversion Long CE position (bought at Put Wall = 23150, Spot SL = 23115)
    pos_mr = ForwardTestPosition(
        model_id="OPTION_BUYING",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV23250CE",
        strike=23250.0,
        option_type="CE",
        leg_type="GWALL_MR_BUY",
        target_delta=0.35,
        entry_price=126.25,
        current_price=126.25,
        lots=10,
        lot_size=65,
        sl_mult=0.0,
        sl_price=0.0,
        spot_entry_price=23160.0,
        spot_sl_price=23115.0,  # Put Wall 23150 - 35
        status="OPEN"
    )
    model.active_positions = [pos_mr]

    # Candle 1: Spot is 23200 (still below TWAP 23300, above SL 23115)
    # Under old logic, this was mistakenly killed by TWAP_CROSS!
    # Under new logic, it must stay OPEN!
    model._evaluate_5m_exits("10:20", spot_candle_5m={"close": 23200.0, "high": 23220.0, "low": 23180.0})
    assert pos_mr.status == "OPEN", "Mean reversion trade must NOT exit on TWAP_CROSS while below TWAP"
    assert len(model.active_positions) == 1

    # Candle 2: Spot breaches below Put Wall SL (Low touches 23110 <= 23115) -> Triggers WALL_BREACH_SL
    model._evaluate_5m_exits("10:25", spot_candle_5m={"close": 23120.0, "high": 23150.0, "low": 23110.0})
    assert pos_mr.status == "WALL_BREACH_SL"
    assert len(model.active_positions) == 0

    # 2. Setup a second Mean Reversion Long CE to test take profit on TWAP_REVERSION
    pos_mr_tp = ForwardTestPosition(
        model_id="OPTION_BUYING",
        underlying="NIFTY",
        expiry_date="2026-11-05",
        symbol="NIFTY26NOV23250CE",
        strike=23250.0,
        option_type="CE",
        leg_type="GWALL_MR_BUY",
        target_delta=0.35,
        entry_price=126.25,
        current_price=126.25,
        lots=10,
        lot_size=65,
        sl_mult=0.0,
        sl_price=0.0,
        spot_entry_price=23160.0,
        spot_sl_price=23115.0,
        status="OPEN"
    )
    model.active_positions = [pos_mr_tp]

    # Candle 3: Spot closes at 23310 (above TWAP 23300) -> Triggers TWAP_REVERSION take-profit!
    model._evaluate_5m_exits("10:30", spot_candle_5m={"close": 23310.0, "high": 23320.0, "low": 23280.0})
    assert pos_mr_tp.status == "TWAP_REVERSION"
    assert len(model.active_positions) == 0



