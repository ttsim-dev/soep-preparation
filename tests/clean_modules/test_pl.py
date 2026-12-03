"""Tests for the pl cleaning module."""

import pandas as pd
import pytest

from soep_preparation.clean_modules.pl import (
    _EMPLOYMENT_ENDED_REASON_HARMONIZED_EN,
    _arbeitslosengeld_received_last_month,
    _confession_specific,
)
from soep_preparation.utilities.data_manipulator import (
    object_to_str_categorical,
    translate_categories,
)


def test_arbeitslosengeld_last_month_prefers_v1_then_fills_from_v2() -> None:
    """The composite takes the all-sample version where present, else the M3-M5 one."""
    all_samples = pd.Series(["[1] Ja", -2, -2], dtype="object")
    m3_to_m5_sample = pd.Series([-2, "[1] Ja", 2], dtype="object")
    result = _arbeitslosengeld_received_last_month(
        all_samples=all_samples, m3_to_m5_sample=m3_to_m5_sample
    )
    assert list(result) == [True, True, False]


def test_arbeitslosengeld_last_month_has_ordered_bool_pyarrow_categories() -> None:
    """The composite carries ordered bool[pyarrow] {True, False} categories."""
    all_samples = pd.Series(["[1] Ja", -2], dtype="object")
    m3_to_m5_sample = pd.Series([-2, 2], dtype="object")
    result = _arbeitslosengeld_received_last_month(
        all_samples=all_samples, m3_to_m5_sample=m3_to_m5_sample
    )
    assert list(result.cat.categories) == [True, False]


@pytest.mark.parametrize(
    ("soep_label", "expected"),
    [
        ("[1] Wegen Betriebsstilllegung", "Plant closure"),
        ("[2] Durch eigene Kuendigung", "Own resignation"),
        ("[3] Durch Kuendigung des Arbeitgebers", "Dismissal by employer"),
        ("[4] Durch Aufloesungsvertrag", "Termination agreement"),
        ("[5] Befristete Beschaeftigung war beendet", "Fixed-term employment ended"),
        ("[6] Erreichen der Altersgrenze", "Reached age limit"),
        (
            "[7] Beurlaubung/Mutterschutz/Elternzeit",
            "Leave of absence / maternity / parental leave",
        ),
        ("[8] Aufgabe der selbstaendigen Taetigkeit", "Gave up self-employment"),
        ("[9] Ende Ausbildung", "Vocational training ended"),
        ("[10] Versetzung auf eigenen Wunsch", "Transfer at own request"),
        ("[11] Versetzung durch Betrieb", "Transfer by employer"),
        ("[12] Rente", "Retirement"),
        ("[13] Sonstife Gruende f-Stellenausscheidung", "Other reasons"),
        ("[14] Mehrfachnennung", "Multiple reasons"),
        (
            "[15] Weil Arbeitserlaubnis nicht verlängert wurde",
            "Work permit not renewed",
        ),
    ],
)
def test_employment_ended_reason_harmonized_translates_soep_label(
    soep_label: str, expected: str
) -> None:
    """Each SOEP `plb0304_h` label maps to its English category."""
    result = translate_categories(
        series=object_to_str_categorical(pd.Series([soep_label], dtype="object")),
        translations=_EMPLOYMENT_ENDED_REASON_HARMONIZED_EN,
    )
    assert result.iloc[0] == expected


def _labels(*values: str) -> pd.Series:
    return pd.Series(list(values), dtype=object)


def test_confession_specific_rebuilds_harmonised_religion() -> None:
    """V42 drops `plh0258_h`; it is rebuilt from the year-specific versions."""
    na = "[-2] trifft nicht zu"
    empty = _labels(na, na, na, na, na, na)
    result = _confession_specific(
        single_choice={
            "plh0258_v3": _labels(na, na, na, na, "[1] Moslem", na),
            "plh0258_v6": _labels(na, na, na, na, na, "[5] Konfessionslos"),
            "plh0258_v7": empty,
            "plh0258_v8": empty,
            "plh0258_v9": _labels(
                "[7] Mitglied einer christlichen Religion",
                "[4] Mitglied einer islamischen Religion",
                "[1] Katholisch",
                na,
                na,
                na,
            ),
        },
        christian_detail=_labels("[3] Christlich orthodoxe Kirche", na, na, na, na, na),
        islamic_detail=_labels(na, "[3] Alevitische", na, na, na, na),
        jewish={"plh0258_v15": empty, "plh0258_v16": empty},
        indicators={
            "plh0258_v1": _labels(na, na, na, "[1] Ja", na, na),
            "plh0258_v2": _labels(na, na, na, "[1] Ja", na, na),
            "plh0258_v4": empty,
            "plh0258_v5": _labels(na, na, na, na, "[1] Ja", na),
            "plh0258_v12": empty,
            "plh0258_v13": empty,
            "plh0258_v14": empty,
        },
    )
    assert result.tolist() == [
        "Christlich orthodox",
        "Alevitische Rel.gemeinschaft",
        "katholisch",
        "Mehrfachnennung",
        "Islamische Religionsgemeinschaft",
        "Konfessionslos",
    ]
