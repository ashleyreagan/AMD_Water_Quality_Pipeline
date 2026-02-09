"""Tests for the vectorized feature engineering pipeline.

Uses a small synthetic dataset to verify that build_features produces
correct stats, trends, ratios, and AMD labels.
"""

import pandas as pd
import numpy as np
import pytest
import sys
import os
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from amd_feature_engineer import build_features, _compute_trend


@pytest.fixture
def sample_csv(tmp_path):
    """Create a minimal AMD-subset CSV with known values."""
    rows = []
    # Site A: pH across 4 years (enough for trend)
    for year in [2018, 2019, 2020, 2021]:
        rows.append({
            "MonitoringLocationIdentifier": "SITE_A",
            "CharacteristicName": "pH",
            "ActivityStartDate": f"{year}-06-15",
            "ResultMeasureValue": 3.0 + (year - 2018) * 0.5,  # 3.0, 3.5, 4.0, 4.5
        })
    # Site A: Iron across 4 years
    for year in [2018, 2019, 2020, 2021]:
        rows.append({
            "MonitoringLocationIdentifier": "SITE_A",
            "CharacteristicName": "Iron",
            "ActivityStartDate": f"{year}-06-15",
            "ResultMeasureValue": 15.0,  # constant → trend = 0
        })
    # Site B: pH only 2 years (not enough for trend)
    for year in [2020, 2021]:
        rows.append({
            "MonitoringLocationIdentifier": "SITE_B",
            "CharacteristicName": "pH",
            "ActivityStartDate": f"{year}-06-15",
            "ResultMeasureValue": 7.0,
        })

    df = pd.DataFrame(rows)
    csv_path = tmp_path / "test_amd_subset.csv"
    df.to_csv(csv_path, index=False)
    return str(csv_path)


def test_build_features_basic(sample_csv):
    feat_df = build_features(sample_csv)

    # Two sites expected
    assert len(feat_df) == 2
    assert set(feat_df["MonitoringLocationIdentifier"]) == {"SITE_A", "SITE_B"}

    # Site A pH mean = (3.0 + 3.5 + 4.0 + 4.5) / 4 = 3.75
    site_a = feat_df[feat_df["MonitoringLocationIdentifier"] == "SITE_A"].iloc[0]
    assert pytest.approx(site_a["pH_mean"], abs=0.01) == 3.75

    # Site A Iron mean = 15.0
    assert pytest.approx(site_a["Iron_mean"], abs=0.01) == 15.0


def test_trend_requires_3_years(sample_csv):
    feat_df = build_features(sample_csv)

    # Site A has 4 years → trend should be computed
    site_a = feat_df[feat_df["MonitoringLocationIdentifier"] == "SITE_A"].iloc[0]
    assert not np.isnan(site_a["pH_trend"])
    assert site_a["pH_trend"] > 0  # pH is increasing

    # Site B has 2 years → trend should be NaN
    site_b = feat_df[feat_df["MonitoringLocationIdentifier"] == "SITE_B"].iloc[0]
    assert np.isnan(site_b["pH_trend"])


def test_amd_impacted_label(sample_csv):
    feat_df = build_features(sample_csv)

    # Site A: pH_mean=3.75 (<5) and Iron_mean=15 (>10) → AMD_impacted = 1
    site_a = feat_df[feat_df["MonitoringLocationIdentifier"] == "SITE_A"].iloc[0]
    assert site_a["AMD_impacted"] == 1

    # Site B: pH_mean=7.0 (>=5), no Iron → AMD_impacted = 0
    site_b = feat_df[feat_df["MonitoringLocationIdentifier"] == "SITE_B"].iloc[0]
    assert site_b["AMD_impacted"] == 0


def test_sentinel_values_removed(tmp_path):
    """Values with abs > 1e5 should be dropped as sentinels."""
    rows = [
        {"MonitoringLocationIdentifier": "S1", "CharacteristicName": "pH",
         "ActivityStartDate": "2020-01-01", "ResultMeasureValue": 999999},
        {"MonitoringLocationIdentifier": "S1", "CharacteristicName": "pH",
         "ActivityStartDate": "2020-06-01", "ResultMeasureValue": 6.5},
    ]
    df = pd.DataFrame(rows)
    csv_path = tmp_path / "sentinel_test.csv"
    df.to_csv(csv_path, index=False)

    feat_df = build_features(str(csv_path))
    site = feat_df[feat_df["MonitoringLocationIdentifier"] == "S1"].iloc[0]
    assert pytest.approx(site["pH_mean"], abs=0.01) == 6.5


def test_compute_trend_function():
    # Perfectly linear: y = 2*x
    group = pd.DataFrame({
        "Year": [2018, 2019, 2020, 2021],
        "ResultMeasureValue": [2.0, 4.0, 6.0, 8.0],
    })
    slope = _compute_trend(group)
    assert pytest.approx(slope, abs=0.01) == 2.0


def test_compute_trend_too_few_years():
    group = pd.DataFrame({
        "Year": [2020, 2020],  # only 1 unique year
        "ResultMeasureValue": [5.0, 6.0],
    })
    assert np.isnan(_compute_trend(group))
