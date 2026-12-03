"""Tests for the pgen cleaning module."""

import pandas as pd
import pytest

from soep_preparation.clean_modules.pgen import (
    _fail_if_expected_categories_absent,
    _first_nationality,
    _self_employed_occupations,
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


def test_first_nationality_prefers_iso3n_and_falls_back_to_legacy() -> None:
    """ISO-3N nationality wins; legacy `pgnation` fills where ISO-3N is missing."""
    nation = pd.Series(
        [
            "[1] Deutschland",
            "[2] Tuerkei",
            "[-2] trifft nicht zu",
            "[-2] trifft nicht zu",
        ],
        dtype=object,
    )
    nation_iso3n = pd.Series(
        [
            "[276] Deutschland",
            "[-1] keine Angabe",
            "[792] Türkei",
            "[-2] trifft nicht zu",
        ],
        dtype=object,
    )
    result = _first_nationality(nation=nation, nation_iso3n=nation_iso3n)
    assert list(result.cat.categories) == ["Germany", "Turkey"]
    assert result.iloc[:3].tolist() == ["Germany", "Turkey", "Turkey"]
    assert pd.isna(result.iloc[3])


def test_first_nationality_fails_on_untranslated_iso3n_label() -> None:
    """An ISO-3N label missing from the translation map fails loudly."""
    nation = pd.Series(["[1] Deutschland"], dtype=object)
    nation_iso3n = pd.Series(["[999] Atlantis"], dtype=object)
    with pytest.raises(ValueError, match="missing from the translation map"):
        _first_nationality(nation=nation, nation_iso3n=nation_iso3n)


def test_self_employed_occupations_match_capitalised_labels() -> None:
    """Self-employment labels are capitalised; V42 also has the typo "Selbssttändige"."""
    occupation = pd.Series(
        [
            "Freiberuflich Tätige mit Hochschulabschluss",
            "Selbstständige Landwirt*innen",
            "Sonstige Selbssttändige, 1-9 Mitarbeitende (ab 1997)",
            "Angestellte mit einfacher Tätigkeit",
        ]
    )
    assert _self_employed_occupations(occupation) == occupation.iloc[:3].tolist()
