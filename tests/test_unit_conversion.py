"""Tests for the unit conversion fix in 00_download_clean_wqx.py.

Validates that conductivity µS/cm → mS/cm conversion only affects
rows matching the conductivity mask, leaving other analytes untouched.
"""

import pandas as pd
import numpy as np
import pytest


def apply_unit_conversion(df):
    """Extracted unit-conversion logic from 00_download_clean_wqx.py."""
    cond_mask = (
        (df["CharacteristicName"] == "Conductivity") &
        (df["ResultMeasure.MeasureUnitCode"].isin(["uS/cm", "µS/cm"]))
    )
    df.loc[cond_mask, "ResultMeasureValue"] = df.loc[cond_mask, "ResultMeasureValue"] / 1000
    return df


def test_conductivity_converted():
    df = pd.DataFrame({
        "CharacteristicName": ["Conductivity", "Conductivity"],
        "ResultMeasure.MeasureUnitCode": ["uS/cm", "µS/cm"],
        "ResultMeasureValue": [500.0, 1000.0],
    })
    result = apply_unit_conversion(df)
    assert result["ResultMeasureValue"].tolist() == [0.5, 1.0]


def test_non_conductivity_unchanged():
    df = pd.DataFrame({
        "CharacteristicName": ["Conductivity", "Fe_mgL", "pH"],
        "ResultMeasure.MeasureUnitCode": ["uS/cm", "mg/L", "None"],
        "ResultMeasureValue": [500.0, 3.5, 6.8],
    })
    result = apply_unit_conversion(df)
    assert result["ResultMeasureValue"].tolist() == [0.5, 3.5, 6.8]


def test_conductivity_already_mS_unchanged():
    """Conductivity in mS/cm should NOT be divided again."""
    df = pd.DataFrame({
        "CharacteristicName": ["Conductivity"],
        "ResultMeasure.MeasureUnitCode": ["mS/cm"],
        "ResultMeasureValue": [0.5],
    })
    result = apply_unit_conversion(df)
    assert result["ResultMeasureValue"].tolist() == [0.5]
