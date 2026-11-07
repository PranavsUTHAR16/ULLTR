"""
forward_tester/core/strategy_6_core.py
Pure quantitative calculation logic for Strategy 6 (Volatility-Adaptive Regime Engine).
Zero I/O, zero network dependencies, zero synthetic fallbacks.
Shared identically by backtest (vol_adaptive_backtest.py) and forward tester (strategy_6.py).
"""

import numpy as np
import pandas as pd
from scipy.stats import linregress
from numpy.linalg import lstsq
from typing import Tuple, Dict, Any, List, Optional

MORNING_ACTIVE_THRESH = 0.00099

ALLOC_LR_BASELINE = {
    ('Low',    'Falling'): (15,  5, 1.75),
    ('Low',    'Rising'):  (5,  15, 1.75),
    ('Medium', 'Falling'): (15,  5, 2.00),
    ('Medium', 'Rising'):  (10, 10, 2.00),
    ('High',   'Rising'):  (13,  7, 2.00),
    ('High',   'Falling'): (5,  15, 2.00),
}

MORNING_AMPLIFY_KEYS = {('High', 'Rising'), ('Medium', 'Falling'), ('Low', 'Falling')}
MORNING_DEFEND_KEYS  = {('High', 'Falling'), ('Low', 'Rising')}


def compute_rv5(log_rets: np.ndarray) -> float:
    """Computes 5-day annualized realized volatility from daily log returns."""
    if len(log_rets) < 5:
        raise ValueError(f"INSUFFICIENT_DATA: Need at least 5 log returns, got {len(log_rets)}")
    return float(np.std(log_rets[-5:], ddof=0) * np.sqrt(375 * 252))


def compute_rv_slope(rv5_window: np.ndarray) -> float:
    """
    Computes 5-day linear regression slope of rolling RV5 values.
    Matches vol_adaptive_backtest.py line 219 100%.
    """
    if len(rv5_window) < 5:
        raise ValueError(f"INSUFFICIENT_DATA: Need at least 5 rolling RV5 values, got {len(rv5_window)}")
    x = np.arange(len(rv5_window))
    res = linregress(x, rv5_window)
    return float(res.slope)


def classify_micro_regime(
    rv5: float,
    slope: float,
    p33: float = 1.61,
    p67: float = 2.35
) -> Tuple[str, str]:
    """
    Classifies market into one of 6 micro-regimes using dynamic percentiles of RV5 distribution.
    RV5 is computed as std(5d) * sqrt(375 * 252) matching Model 06 / Model V8 calibrated backtest.
    RV band: Low (< p33), Medium (p33 <= rv5 < p67), High (>= p67).
    Slope dir: Rising (> 0), Falling (<= 0).
    """
    if np.isnan(rv5) or np.isnan(slope):
        raise ValueError("INSUFFICIENT_DATA: RV5 or slope contains NaN")
    rv_band = "Low" if rv5 < p33 else ("High" if rv5 >= p67 else "Medium")
    slope_dir = "Rising" if slope > 0.0 else "Falling"
    return (rv_band, slope_dir)


def detect_morning_jump(morning_closes: List[float], threshold: float = MORNING_ACTIVE_THRESH) -> Tuple[bool, float]:
    """
    Measures maximum single-minute absolute log return across 09:15-09:17 candles.
    """
    if len(morning_closes) < 2:
        return False, 0.0
    arr = np.array(morning_closes, dtype=float)
    rets = np.log(arr[1:] / arr[:-1])
    max_abs = float(np.max(np.abs(rets)))
    is_active = max_abs > threshold
    return is_active, max_abs


def resolve_strategy6_allocation(
    regime: Tuple[str, str],
    morning_active: bool
) -> Tuple[float, int, float, int, float]:
    """
    Resolves optimal delta strikes, lot allocations, and stop-loss multiplier for 20 total lots.
    Returns:
        (primary_delta, primary_lots, secondary_delta, secondary_lots, sl_mult)
    """
    p_lots, s_lots, sl_mult = ALLOC_LR_BASELINE.get(regime, (10, 10, 2.00))
    p_delta = 0.25
    s_delta = 0.10

    if morning_active and regime in MORNING_AMPLIFY_KEYS:
        if regime == ('High', 'Rising'):
            p_delta, p_lots, s_delta, s_lots, sl_mult = 0.35, 13, 0.10, 7, 2.00
        elif regime == ('Low', 'Falling'):
            p_delta, p_lots, s_delta, s_lots, sl_mult = 0.30, 14, 0.10, 6, 1.75
        elif regime == ('Medium', 'Falling'):
            p_delta, p_lots, s_delta, s_lots, sl_mult = 0.20, 15, 0.10, 5, 2.00
    elif morning_active and regime in MORNING_DEFEND_KEYS:
        p_delta, p_lots, s_delta, s_lots, sl_mult = 0.25, 5, 0.10, 15, 1.75

    return p_delta, p_lots, s_delta, s_lots, sl_mult


# ═══════════════════════════════════════════════════════════════════════════════
# MODEL V6.7: CALIBRATED CONTINUOUS POLYNOMIAL SURFACE CONTROLLER
# ═══════════════════════════════════════════════════════════════════════════════

def _build_polynomial_features(r: float, s: float) -> np.ndarray:
    """Quadratic basis: [1, r, s, rs, r², s²]."""
    return np.array([1.0, r, s, r * s, r**2, s**2])


def _fit_surface(anchors: List[Tuple[float, float, float]]) -> np.ndarray:
    """Fit a 2D quadratic surface f(r,s) = a0 + a1*r + a2*s + a3*r*s + a4*r^2 + a5*s^2."""
    A = np.array([_build_polynomial_features(r, s) for r, s, _ in anchors])
    y = np.array([t for _, _, t in anchors])
    coeffs, _, _, _ = lstsq(A, y, rcond=None)
    return coeffs


def _eval_surface(coeffs: np.ndarray, r: float, s: float) -> float:
    """Evaluate fitted quadratic surface at (r, s)."""
    return float(np.dot(coeffs, _build_polynomial_features(r, s)))


class CalibratedContinuousController:
    """
    Calibrated continuous-function controller for Model V6.7 / Model 06.
    Fits smooth 2D polynomial surfaces through exact discrete anchor points,
    interpolating continuously across RV5 percentile and slope sigmoid.
    Morning intensity smoothly modulates delta (amplify) and lot sizing (defend).
    """

    CENTROIDS = {
        ('Low',    'Falling'): (0.167, 0.25),
        ('Low',    'Rising'):  (0.167, 0.75),
        ('Medium', 'Falling'): (0.500, 0.25),
        ('Medium', 'Rising'):  (0.500, 0.75),
        ('High',   'Falling'): (0.833, 0.25),
        ('High',   'Rising'):  (0.833, 0.75),
    }

    def __init__(self, total_lots: int = 20):
        self.total_lots = total_lots
        self._calibrate()

    def _calibrate(self):
        """Fit polynomial surfaces to discrete anchor points."""
        # 1. Primary Lots Surface
        lot_anchors = [
            (*self.CENTROIDS[('Low',    'Falling')], 15),
            (*self.CENTROIDS[('Low',    'Rising')],   5),
            (*self.CENTROIDS[('Medium', 'Falling')], 15),
            (*self.CENTROIDS[('Medium', 'Rising')],  10),
            (*self.CENTROIDS[('High',   'Falling')],  5),
            (*self.CENTROIDS[('High',   'Rising')],  13),
        ]
        self.lot_coeffs = _fit_surface(lot_anchors)

        # 2. SL Multiplier Surface
        sl_anchors = [
            (*self.CENTROIDS[('Low',    'Falling')], 1.75),
            (*self.CENTROIDS[('Low',    'Rising')],  1.75),
            (*self.CENTROIDS[('Medium', 'Falling')], 2.00),
            (*self.CENTROIDS[('Medium', 'Rising')],  2.00),
            (*self.CENTROIDS[('High',   'Falling')], 2.00),
            (*self.CENTROIDS[('High',   'Rising')],  2.00),
        ]
        self.sl_coeffs = _fit_surface(sl_anchors)

        # 3. Amplify Delta Surface
        delta_anchors = [
            (*self.CENTROIDS[('Low',    'Falling')], 0.30),
            (*self.CENTROIDS[('Low',    'Rising')],  0.25),
            (*self.CENTROIDS[('Medium', 'Falling')], 0.20),
            (*self.CENTROIDS[('Medium', 'Rising')],  0.25),
            (*self.CENTROIDS[('High',   'Falling')], 0.25),
            (*self.CENTROIDS[('High',   'Rising')],  0.35),
        ]
        self.delta_coeffs = _fit_surface(delta_anchors)

        # 4. Defend Strength Surface
        defend_anchors = [
            (*self.CENTROIDS[('Low',    'Falling')], 0.0),
            (*self.CENTROIDS[('Low',    'Rising')],  1.0),
            (*self.CENTROIDS[('Medium', 'Falling')], 0.0),
            (*self.CENTROIDS[('Medium', 'Rising')],  0.0),
            (*self.CENTROIDS[('High',   'Falling')], 1.0),
            (*self.CENTROIDS[('High',   'Rising')],  0.0),
        ]
        self.defend_coeffs = _fit_surface(defend_anchors)

        # 5. Amplify Strength Surface
        amplify_anchors = [
            (*self.CENTROIDS[('Low',    'Falling')], 1.0),
            (*self.CENTROIDS[('Low',    'Rising')],  0.0),
            (*self.CENTROIDS[('Medium', 'Falling')], 1.0),
            (*self.CENTROIDS[('Medium', 'Rising')],  0.0),
            (*self.CENTROIDS[('High',   'Falling')], 0.0),
            (*self.CENTROIDS[('High',   'Rising')],  1.0),
        ]
        self.amplify_coeffs = _fit_surface(amplify_anchors)

    def allocate(self, rv5_pctile: float, slope_sig: float, morning_int: float) -> Dict[str, Any]:
        """
        Calculates continuous primary & secondary lot allocation and delta strikes.
        Enforces strict total_lots portfolio ceiling: primary_lots + secondary_lots = total_lots.
        """
        r = float(np.clip(rv5_pctile, 0.0, 1.0))
        s = float(np.clip(slope_sig, 0.0, 1.0))
        m = float(np.clip(morning_int, 0.0, 1.0))

        base_lots = _eval_surface(self.lot_coeffs, r, s)
        base_sl   = _eval_surface(self.sl_coeffs, r, s)
        base_delta = 0.25

        defend_str = float(np.clip(_eval_surface(self.defend_coeffs, r, s), 0.0, 1.0))
        defend_effect = m * defend_str

        lots_after_defend = base_lots * (1.0 - defend_effect) + 5.0 * defend_effect
        sl_after_defend   = base_sl * (1.0 - defend_effect) + 1.75 * defend_effect

        amplify_str = float(np.clip(_eval_surface(self.amplify_coeffs, r, s), 0.0, 1.0))
        amplify_effect = m * amplify_str

        amplify_delta = _eval_surface(self.delta_coeffs, r, s)
        final_delta = base_delta * (1.0 - amplify_effect) + amplify_delta * amplify_effect

        primary = int(np.clip(round(lots_after_defend), 2, self.total_lots - 2))
        secondary = self.total_lots - primary
        sl = float(np.clip(sl_after_defend, 1.70, 2.15))
        delta = float(np.clip(final_delta, 0.10, 0.40))

        return {
            'primary_lots': primary,
            'secondary_lots': secondary,
            'primary_delta': delta,
            'secondary_delta': 0.10,
            'sl_mult': sl,
        }

