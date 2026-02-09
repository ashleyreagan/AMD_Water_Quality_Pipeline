"""Tests that chemistry_standardize and cleanup_unify can be imported
without executing side effects (i.e., they have proper __main__ guards).
"""

import importlib
import sys
import os
import pytest


def test_chemistry_standardize_importable():
    """Importing chemistry_standardize should NOT execute any I/O."""
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
    # If the __main__ guard is missing, this will raise FileNotFoundError
    # because it tries to read data_outputs/PA_wq_joined_mine_hydro.parquet
    mod = importlib.import_module("chemistry_standardize")
    assert hasattr(mod, "standardize_chemistry")


def test_cleanup_unify_importable():
    """Importing cleanup_unify should NOT execute any I/O."""
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
    mod = importlib.import_module("cleanup_unify")
    assert hasattr(mod, "cleanup_and_unify")
