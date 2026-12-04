"""Tests for the pgen cleaning module."""

from collections.abc import Callable

import pandas as pd
import pytest

from soep_preparation.clean_modules.pgen import (
    _fail_if_expected_categories_absent,
    _self_employed_occupations,
    clean,
)


def test_fail_if_expected_categories_absent_raises_on_missing_label() -> None:
    """A label absent from the data's categories fails loudly."""
    series = pd.Series(["a", "b"], dtype="category")
    with pytest.raises(ValueError, match="absent from the data"):
        _fail_if_expected_categories_absent(series=series, expected=["a", "c"])


def test_fail_if_expected_categories_absent_passes_when_all_present() -> None:
    """No error when every expected label is among the categories."""
    series = pd.Series(["a", "b"], dtype="category")
    _fail_if_expected_categories_absent(series=series, expected=["a", "b"])


def test_self_employed_occupations_match_capitalised_labels() -> None:
    """Self-employment labels are capitalised; one has the typo "Selbssttändige"."""
    occupation = pd.Series(
        [
            "Freiberuflich Tätige mit Hochschulabschluss",
            "Selbstständige Landwirt*innen",
            "Sonstige Selbssttändige, 1-9 Mitarbeitende (ab 1997)",
            "Angestellte mit einfacher Tätigkeit",
        ]
    )
    assert _self_employed_occupations(occupation) == occupation.iloc[:3].tolist()


def test_clean_translates_first_nationality(
    make_raw_data: Callable[..., pd.DataFrame],
) -> None:
    """`pgnationiso3n` labels become English country names."""
    occupations = [
        "[10] Auszubildende (1984-1999)",
        "[11] Auszubildende, gewerblich-technisch (ab 2000)",
        "[12] Auszubildende, kaufmännisch (ab 2000)",
        "[13] NE: in Ausbildung, inkl. Weiterbildung, Berufsausbildung, Lehre",
        "[14] Volontär*innen, Praktikant*innen",
    ]
    raw_data = make_raw_data(
        module="pgen",
        columns={
            "pgstib": occupations,
            "pgnationiso3n": [
                "[276] Deutschland",
                "[792] Türkei",
                "[-1] keine Angabe",
                "[276] Deutschland",
                "[276] Deutschland",
            ],
        },
    )
    out = clean(raw_data)
    assert out["first_nationality"].iloc[:2].tolist() == ["Germany", "Turkey"]
    assert pd.isna(out["first_nationality"].iloc[2])
