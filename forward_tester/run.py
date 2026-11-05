# forward_tester/run.py
import argparse
import sys
import os
import time
from datetime import datetime, time as dtime

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from forward_tester.engine import MultiModelEngine
from forward_tester.config import MultiModelConfig
from forward_tester.raw_logger import RawInputLogger
from expiry_manager import is_market_open_today

def run_live(engine: MultiModelEngine):
    """Runs the live Multi-Model execution loop during market hours."""
    print("Starting Forward Tester (Model 1: Strategy 6 [20 Lots]) in LIVE mode...")
    
    if not is_market_open_today():
        print("🔴 NSE Exchange is CLOSED today. Forward Tester will not trade. Exiting.")
        sys.exit(0)
        
    print("🟢 NSE Exchange is OPEN today. Initiating execution loop...")
    
    today_str = datetime.now().strftime("%Y-%m-%d")
    raw_logger = RawInputLogger(
        log_dir=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "forward_tester", "raw_logs"),
        session_date=today_str
    )
    engine.data_client.raw_logger = raw_logger
    
    entry_h, entry_m, entry_s = engine.config.strategy6.entry_time  # 09:18:01
    exit_h, exit_m, exit_s = 15, 0, 5                                # Runs through 15:00:05 for Strategy 6 squareoff
    
    # BUG-25 FIX: Only block re-entry if there are currently ACTIVE positions.
    # Closed positions from a prior session or earlier that day must not prevent
    # new entries (false positive from position recovery on restart).
    entry_triggered = len(engine.strategy6.active_positions) > 0

    eod_squareoff_done = False
    last_render_time = 0.0
    last_telegram_time = time.time()
    last_heartbeat_hour = -1
    market_open_refreshed = False
    last_1m_candle_minute = -1
    last_5m_candle_minute = -1
    
    while True:
        try:
            now_dt = datetime.now()
            now = now_dt.time()
            
            # 1. Market Open Re-initialization & Morning Telegram Broadcast at 09:15 AM
            if not market_open_refreshed and now >= dtime(9, 15, 0) and now < dtime(exit_h, exit_m, exit_s):
                print("🔔 Market Open detected (09:15 IST). Refreshing option chains and day state from Redis...")
                engine.init_trading_day(now_dt.strftime("%Y-%m-%d"))
                engine.load_saved_positions()
                engine.send_telegram_morning_heartbeat()
                market_open_refreshed = True

            # 1b. Ahead-of-Time (AOT) Pre-computation Stages (09:15:05, 09:17:58, 09:17:59)
            if not entry_triggered and hasattr(engine, "precompute_aot_stages"):
                engine.precompute_aot_stages(now_dt.hour, now_dt.minute, now_dt.second)

            # 2. Check 09:18:00 AM Strategy 6 Entry (Armed with Microsecond Precision)
            if not entry_triggered and now < dtime(15, 0, 0):
                # If within 500ms of entry, arm precision clock wheel to hit 09:18:00.000 sharp
                if (now_dt.hour, now_dt.minute) == (entry_h, entry_m) and now_dt.second == (entry_s - 1 if entry_s > 0 else 59) and now_dt.microsecond >= 500_000:
                    from forward_tester.streaming_engine import HighPrecisionClock
                    HighPrecisionClock.wait_until_sharp_time(entry_h, entry_m, entry_s)
                    now_dt = datetime.now()
                    now = now_dt.time()

                if now >= dtime(entry_h, entry_m, entry_s):
                    if not engine.strategy6.expiry:
                        engine.init_trading_day(now_dt.strftime("%Y-%m-%d"))
                    engine.execute_0918_dual_model_entry()
                    if len(engine.strategy6.active_positions) > 0:
                        entry_triggered = True

            # 3. Detect 1-Minute and 5-Minute Candle Closes (Strict Candle Close Execution)
            if now_dt.minute != last_1m_candle_minute:
                candle_time_str = now_dt.strftime("%H:%M")
                # Evaluate 1-min candle close SL / Safe Wing Harvesting
                engine.on_1m_candle_close(current_time_str=candle_time_str)
                last_1m_candle_minute = now_dt.minute

                # Evaluate 5-min candle close for Option Buying signals & exits
                if now_dt.minute % 5 == 0 and now_dt.minute != last_5m_candle_minute:
                    engine.on_5m_candle_close(current_time_str=candle_time_str)
                    last_5m_candle_minute = now_dt.minute
                
            # 4. Monitor active positions (Updates live MTM telemetry; strictly no intra-candle tick exits)
            engine.update_and_monitor()
                
            # 5. Render terminal status dashboard once per second
            if time.time() - last_render_time >= 1.0:
                engine.render_dashboard()
                last_render_time = time.time()

            # 6. Send 15-second Telegram model updates while positions are active
            if (engine.active_positions or engine.closed_positions) and (time.time() - last_telegram_time >= 15.0):
                engine.send_telegram_model_periodic_updates()
                last_telegram_time = time.time()

            # 7. Send Hourly Telegram Heartbeat when idle (10:00, 11:00, 12:00, 13:00, 14:00)
            if not engine.active_positions and now_dt.minute == 0 and now_dt.hour != last_heartbeat_hour and 9 <= now_dt.hour <= 15:
                engine.send_telegram_periodic_heartbeat()
                last_heartbeat_hour = now_dt.hour

            # 8. Check 15:00:00 Squareoff for Strategy 6 & Option Buying & EOD Broadcast
            if not eod_squareoff_done and now >= dtime(15, 0, 0):
                engine.execute_eod_squareoff()
                eod_squareoff_done = True
                print("\n🏁 15:00:00 Strategy 6 & Option Buying squared off and EOD broadcast sent.")

            # 9. Check 15:00:05 Session Exit
            if now >= dtime(exit_h, exit_m, exit_s):
                print("\n🏁 15:00:05 Trading session completed. Exiting forward test loop.")
                raw_logger.close()
                break
                
            time.sleep(0.005)
            
        except KeyboardInterrupt:
            print("\n👋 Keyboard interrupt received. Exiting gracefully...")
            if engine.active_positions:
                engine.execute_eod_squareoff()
            raw_logger.close()
            break
        except Exception as e:
            print(f"⚠️ Error in execution loop: {e}")
            time.sleep(5.0)

def run_dry_run(engine: MultiModelEngine):
    """Simulates Model V6.6 Volatility Selling Forward Tester (Strategy 6 @ 20 Lots)."""
    s6_lots = engine.config.strategy6.total_lots
    ob_enabled = getattr(engine.config.option_buying, "enabled", False)
    print("=" * 85)
    if ob_enabled:
        print(f"🏃 RUNNING MODEL V8 BARBELL PORTFOLIO DRY-RUN SIMULATION")
        print(f"  • Tranche 1: STRATEGY_6 / Model V6.6 (Theta Seller @ {s6_lots} Lots / ₹50L Cap)")
        print(f"  • Tranche 2: OPTION_BUYING (Long Convexity <=155 Premium / 2-20 Dynamic Lots)")
    else:
        print(f"🏃 RUNNING MODEL V6.6 VOLATILITY SELLING DRY-RUN SIMULATION")
        print(f"  • Model V6.6: STRATEGY_6 (Adaptive Volatility Selling @ {s6_lots} Lots / ₹50L Cap)")
        print(f"  • Option Buying: [DISCONTINUED / DISABLED]")
    print("=" * 85)
    
    print(f"\nStep 1: Simulating Strategy 6 09:18 AM Entry ({s6_lots} Lots)...")
    engine.execute_0918_dual_model_entry()
    
    if ob_enabled:
        print("\nStep 2: Simulating 5-Minute Candle Close Check for Option Buying...")
        engine.on_5m_candle_close()

    time.sleep(1.0)
    engine.render_dashboard()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Forward Tester (Model V6.6: Strategy 6 [20 Lots])")
    parser.add_argument("--dry-run", action="store_true", help="Run in dry-run simulation mode")
    parser.add_argument("--live", action="store_true", help="Run in live continuous polling mode")
    args = parser.parse_args()
    
    config = MultiModelConfig()
    engine = MultiModelEngine(config=config, dry_run=args.dry_run)
    
    if args.dry_run:
        run_dry_run(engine)
    else:
        run_live(engine)
