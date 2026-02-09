"""Tests for the safe_ratio function in amd_feature_engineer.py.

Validates that divide-by-zero returns NaN instead of inf.
"""

import pandas as pd
import numpy as np
import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from amd_feature_engineer import safe_ratio


def test_normal_division():
    num = pd.Series([10.0, 20.0, 30.0])
    den = pd.Series([2.0, 4.0, 5.0])
    result = safe_ratio(num, den)
    expected = pd.Series([5.0, 5.0, 6.0])
    pd.testing.assert_series_equal(result, expected)


def test_zero_denominator_returns_nan():
    num = pd.Series([10.0, 20.0])
    den = pd.Series([0.0, 5.0])
    result = safe_ratio(num, den)
    assert np.isnan(result.iloc[0])
    assert result.iloc[1] == 4.0


def test_negative_zero_denominator_returns_nan():
    num = pd.Series([10.0])
    den = pd.Series([-0.0])
    result = safe_ratio(num, den)
    assert np.isnan(result.iloc[0])


def test_nan_inputs_propagate():
    num = pd.Series([np.nan, 10.0])
    den = pd.Series([5.0, np.nan])
    result = safe_ratio(num, den)
    assert np.isnan(result.iloc[0])
    assert np.isnan(result.iloc[1])


def test_both_zero_returns_nan():
    num = pd.Series([0.0])
    den = pd.Series([0.0])
    result = safe_ratio(num, den)
    assert np.isnan(result.iloc[0])
