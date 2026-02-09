#!/usr/bin/env python3
"""
AMD Feature Engineering – v2.0 (vectorized, fault-tolerant)
Generates per-site AMD features for ML from the AMD-subset CSV.
Handles malformed CSV rows, coerces numerics, and drops sentinel outliers.

v2.0 changes:
  - Replaced nested Python loops with vectorized pivot/agg operations
  - Fixed divide-by-zero producing inf (now returns NaN)
  - Removed unused safe_div; replaced with safe_ratio
  - Vectorized trend computation via grouped apply
"""

import pandas as pd
import numpy as np
from scipy.stats import linregress
import argparse, os, sys

AMD_PARAMS = ["pH", "Iron", "Manganese", "Aluminum", "Sulfate", "Alkalinity", "Specific conductance"]
USECOLS = [
    "MonitoringLocationIdentifier",
    "CharacteristicName",
    "ActivityStartDate",
    "ResultMeasureValue"
]

def safe_read_csv(path: str) -> pd.DataFrame:
    # Try given path; if missing, also look under data_raw/chemistry/
    if not os.path.exists(path):
        alt = os.path.join("data_raw", "chemistry", os.path.basename(path))
        if os.path.exists(alt):
            print(f"📂 Using fallback path: {alt}")
            path = alt
        else:
            print(f"❌ File not found: {path}")
            sys.exit(1)

    print(f"📥 Loading {os.path.basename(path)} (fault-tolerant reader)…")
    df = pd.read_csv(
        path,
        usecols=lambda c: c in USECOLS,  # only the columns we need
        low_memory=False,
        on_bad_lines="skip",
        encoding="utf-8"
    )
    return df


def safe_ratio(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    """Divide two Series, returning NaN where denominator is zero or null."""
    result = numerator / denominator
    result = result.replace([np.inf, -np.inf], np.nan)
    return result


def _compute_trend(group):
    """Compute linear trend slope for a site×parameter group. Returns NaN if < 3 years."""
    if group["Year"].nunique() <= 2:
        return np.nan
    return linregress(group["Year"], group["ResultMeasureValue"]).slope


def build_features(input_path: str):
    print(f"\n🧠 Building ML feature matrix from {os.path.basename(input_path)} …")

    df = safe_read_csv(input_path)

    # Basic parse & filter
    df["ActivityStartDate"] = pd.to_datetime(df["ActivityStartDate"], errors="coerce")
    df["Year"] = df["ActivityStartDate"].dt.year
    df["ResultMeasureValue"] = pd.to_numeric(df["ResultMeasureValue"], errors="coerce")
    df = df.dropna(subset=["Year", "ResultMeasureValue", "CharacteristicName", "MonitoringLocationIdentifier"])

    # Keep AMD parameters only
    df = df[df["CharacteristicName"].isin(AMD_PARAMS)]

    # Remove obvious sentinel/outlier values often present in WQP exports
    # (999999 etc.). Keep legitimate negatives (e.g., alkalinity can be < 0).
    df.loc[df["ResultMeasureValue"].abs() > 1e5, "ResultMeasureValue"] = np.nan
    df = df.dropna(subset=["ResultMeasureValue"])

    print(f"✅ Rows after cleaning/filtering: {len(df):,}")

    # Aggregate mean by site × parameter × year
    grouped = (
        df.groupby(["MonitoringLocationIdentifier", "CharacteristicName", "Year"])["ResultMeasureValue"]
          .mean()
          .reset_index()
    )

    # --- Vectorized stats (replaces nested Python loop) ---
    stats = (
        grouped.groupby(["MonitoringLocationIdentifier", "CharacteristicName"])["ResultMeasureValue"]
        .agg(["mean", "median", "std", "min", "max"])
        .reset_index()
    )
    # ddof=0 to match original behavior
    stats_ddof0 = (
        grouped.groupby(["MonitoringLocationIdentifier", "CharacteristicName"])["ResultMeasureValue"]
        .agg(std0=lambda x: x.std(ddof=0))
        .reset_index()
    )
    stats = stats.merge(stats_ddof0, on=["MonitoringLocationIdentifier", "CharacteristicName"])
    stats.drop(columns=["std"], inplace=True)
    stats.rename(columns={"std0": "std"}, inplace=True)

    n_years = (
        grouped.groupby(["MonitoringLocationIdentifier", "CharacteristicName"])["Year"]
        .nunique()
        .reset_index()
        .rename(columns={"Year": "n_years"})
    )
    stats = stats.merge(n_years, on=["MonitoringLocationIdentifier", "CharacteristicName"])

    # --- Vectorized trend computation ---
    trends = (
        grouped.groupby(["MonitoringLocationIdentifier", "CharacteristicName"])
        .apply(_compute_trend, include_groups=False)
        .reset_index()
        .rename(columns={0: "trend"})
    )
    stats = stats.merge(trends, on=["MonitoringLocationIdentifier", "CharacteristicName"])

    # --- Pivot from long to wide (one row per site, columns = param_stat) ---
    stat_names = ["mean", "median", "std", "min", "max", "n_years", "trend"]
    pivot_parts = []
    for stat_name in stat_names:
        part = stats.pivot(
            index="MonitoringLocationIdentifier",
            columns="CharacteristicName",
            values=stat_name
        )
        part.columns = [f"{col}_{stat_name}" for col in part.columns]
        pivot_parts.append(part)

    feat_df = pd.concat(pivot_parts, axis=1).reset_index()

    # --- Derived ratios (safe: returns NaN instead of inf) ---
    if "Iron_mean" in feat_df.columns and "Manganese_mean" in feat_df.columns:
        feat_df["Fe_Mn_ratio"] = safe_ratio(feat_df["Iron_mean"], feat_df["Manganese_mean"])
    else:
        feat_df["Fe_Mn_ratio"] = np.nan

    if "Iron_mean" in feat_df.columns and "Sulfate_mean" in feat_df.columns:
        feat_df["Fe_Sulfate_ratio"] = safe_ratio(feat_df["Iron_mean"], feat_df["Sulfate_mean"])
    else:
        feat_df["Fe_Sulfate_ratio"] = np.nan

    # AMD impact label (simple initial rule; can be refined later)
    feat_df["AMD_impacted"] = np.where(
        (feat_df.get("pH_mean", np.nan) < 5) | (feat_df.get("Iron_mean", np.nan) > 10),
        1, 0
    )

    # Output path mirrors input, replacing suffix
    out_path = os.path.splitext(input_path)[0].replace("_AMDsubset", "_AMD_features.csv")
    # If input wasn't the AMDsubset name, default next to input filename
    if out_path == os.path.splitext(input_path)[0]:
        out_path = os.path.splitext(input_path)[0] + "_AMD_features.csv"

    feat_df.to_csv(out_path, index=False)
    print(f"💾 Feature table saved → {out_path}")
    print(f"📊 Sites: {feat_df.shape[0]} | Features: {feat_df.shape[1]}")

    # Quick sanity print
    cols_show = [c for c in ["pH_mean", "Iron_mean", "Sulfate_mean", "Fe_Mn_ratio", "Fe_Sulfate_ratio", "AMD_impacted"] if c in feat_df.columns]
    print("\n🔎 Sample:")
    print(feat_df[["MonitoringLocationIdentifier"] + cols_show].head(8).to_string(index=False))

    return feat_df

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Generate AMD ML feature matrix from WQX AMD subset (robust).")
    ap.add_argument("--input", required=True, help="Path to AMD subset CSV (e.g., wqx_pa_sites_merged_AMDsubset.csv)")
    args = ap.parse_args()
    build_features(args.input)
