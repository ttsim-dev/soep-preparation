"""Tests for the ppathl cleaning module."""

from collections.abc import Callable

import pandas as pd

from soep_preparation.clean_modules.ppathl import clean, clean_year_of_death


def test_clean_year_of_death_keeps_known_years() -> None:
    """A recorded year of death passes through as an integer."""
    out = clean_year_of_death(pd.Series([2015, -2], dtype="object"))
    assert out.iloc[0] == 2015


def test_clean_year_of_death_marks_persons_not_known_dead_missing() -> None:
    """`-2` (not known to be deceased) becomes missing."""
    out = clean_year_of_death(pd.Series([2015, -2], dtype="object"))
    assert pd.isna(out.iloc[1])


def test_clean_year_of_death_marks_unknown_years_missing() -> None:
    """`-1` (deceased, year unknown) becomes missing."""
    out = clean_year_of_death(pd.Series([2015, -1], dtype="object"))
    assert pd.isna(out.iloc[1])


def test_clean_translates_immigration_history(
    make_raw_data: Callable[..., pd.DataFrame],
) -> None:
    """`mighist` and `mighist_info` labels become English; missing codes become NA."""
    raw_data = make_raw_data(
        module="ppathl",
        columns={
            "mighist": [
                "[1] Ohne Einwanderungsgeschichte",
                "[3] Nachkommen eingewandeter Person ",
                "[-1] keine Angabe",
            ],
            "mighist_info": [
                "[1] Keine (Gross-)Elterninformation",
                "[2] Mind. 1 (Gross-)Elterninformation verfuegbar",
                "[2] Mind. 1 (Gross-)Elterninformation verfuegbar",
            ],
        },
    )
    out = clean(raw_data)
    assert out["immigration_history"].iloc[:2].tolist() == [
        "Without immigration history",
        "Descendants of immigrants",
    ]
    assert pd.isna(out["immigration_history"].iloc[2])
    assert out["immigration_history_info"].tolist() == [
        "No (grand-)parental information",
        "At least one (grand-)parental information available",
        "At least one (grand-)parental information available",
    ]
