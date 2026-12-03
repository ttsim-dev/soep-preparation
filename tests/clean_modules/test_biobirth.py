"""Tests for the biobirth cleaning module."""

import pandas as pd

from soep_preparation.clean_modules.biobirth import (
    _number_of_children,
    drop_unlisted_children,
)

CHILD_VARIABLES = ["tmp_birth_year_child", "tmp_p_id_child"]
PARENT, CHILDLESS = 10, 20


def _long() -> pd.DataFrame:
    """Two enumeration slots for a mother of one child and a childless person."""
    return pd.DataFrame(
        {
            "hh_id_original": [1, 1, 2, 2],
            "p_id": [PARENT, PARENT, CHILDLESS, CHILDLESS],
            "tmp_child_number": [1, 2, 1, 2],
            "tmp_number_of_children": [1, 1, 0, 0],
            "tmp_birth_year_child": [1980, None, None, None],
            "tmp_p_id_child": [11, None, None, None],
        }
    )


def test_drop_unlisted_children_keeps_one_row_per_listed_child() -> None:
    """A parent keeps the slots holding a child and no others."""
    out = drop_unlisted_children(_long(), child_variables=CHILD_VARIABLES)
    assert out.loc[out["p_id"] == PARENT, "tmp_birth_year_child"].tolist() == [1980]


def test_drop_unlisted_children_keeps_a_person_without_children() -> None:
    """A person who lists no child keeps one row with their number of children."""
    out = drop_unlisted_children(_long(), child_variables=CHILD_VARIABLES)
    assert out.loc[out["p_id"] == CHILDLESS, "tmp_number_of_children"].tolist() == [0]


def test_drop_unlisted_children_marks_the_child_number_missing_without_children() -> (
    None
):
    """The row of a person without a listed child carries no child number."""
    out = drop_unlisted_children(_long(), child_variables=CHILD_VARIABLES)
    assert out.loc[out["p_id"] == CHILDLESS, "tmp_child_number"].isna().all()


def test_drop_unlisted_children_keeps_persons_without_a_household_id() -> None:
    """A missing original household id does not drop a person's rows."""
    long = _long().assign(hh_id_original=pd.array([1, 1, None, None], dtype="Int64"))
    out = drop_unlisted_children(long, child_variables=CHILD_VARIABLES)
    assert out["p_id"].tolist() == [PARENT, CHILDLESS]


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
