"""Tests for the biobirth cleaning module."""

import pandas as pd

from soep_preparation.clean_modules.biobirth import _number_of_children


def test_number_of_children_from_numeric_sumkids() -> None:
    """V42 ships `sumkids` as plain numbers; negative codes become NA."""
    out = _number_of_children(pd.Series([0.0, 2.0, -1.0]))
    assert out.iloc[:2].tolist() == [0, 2]
    assert pd.isna(out.iloc[2])


def test_number_of_children_from_labelled_sumkids() -> None:
    """Up to V41 `sumkids` is value-labelled (object dtype)."""
    out = _number_of_children(pd.Series([0, 3, "[-1] keine Angabe"], dtype="object"))
    assert out.iloc[:2].tolist() == [0, 3]
    assert pd.isna(out.iloc[2])
