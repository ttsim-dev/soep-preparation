"""Clean and convert SOEP biobirth variables to appropriate data types."""

import pandas as pd

from soep_preparation.utilities import month_mapping
from soep_preparation.utilities.data_manipulator import (
    apply_smallest_int_dtype,
    float_to_int,
    object_to_int,
)


def _number_of_children(sumkids: pd.Series) -> pd.Series:
    """Clean the number of children from `sumkids`.

    Up to V41 `sumkids` is value-labelled (object dtype); from V42 on it is plain
    numeric, with SOEP's negative missing codes.

    Args:
        sumkids: The raw `sumkids` Series.

    Returns:
        The number of children as an integer Series, missing codes as NA.
    """
    if sumkids.dtype == "object":
        return object_to_int(sumkids)
    return float_to_int(sumkids, code_negative_values_as_na=True)


def clean(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Create cleaned variables from the biobirth module.

    Args:
        raw_data: The raw biobirth data.

    Returns:
        The processed biobirth data.
    """
    wide = pd.DataFrame()
    wide["hh_id_original"] = object_to_int(raw_data["cid"])
    wide["p_id"] = apply_smallest_int_dtype(raw_data["pid"])

    wide["tmp_number_of_children"] = _number_of_children(raw_data["sumkids"])
    # the personal id of children (kidpnr) only exists for the first 9 children
    wide["tmp_p_id_child_1"] = object_to_int(raw_data["kidpnr01"])
    wide["tmp_birth_year_child_1"] = object_to_int(raw_data["kidgeb01"])
    wide["tmp_birth_month_child_1"] = object_to_int(
        raw_data["kidmon01"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_2"] = object_to_int(raw_data["kidpnr02"])
    wide["tmp_birth_year_child_2"] = object_to_int(raw_data["kidgeb02"])
    wide["tmp_birth_month_child_2"] = object_to_int(
        raw_data["kidmon02"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_3"] = object_to_int(raw_data["kidpnr03"])
    wide["tmp_birth_year_child_3"] = object_to_int(raw_data["kidgeb03"])
    wide["tmp_birth_month_child_3"] = object_to_int(
        raw_data["kidmon03"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_4"] = object_to_int(raw_data["kidpnr04"])
    wide["tmp_birth_year_child_4"] = object_to_int(raw_data["kidgeb04"])
    wide["tmp_birth_month_child_4"] = object_to_int(
        raw_data["kidmon04"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_5"] = object_to_int(raw_data["kidpnr05"])
    wide["tmp_birth_year_child_5"] = object_to_int(raw_data["kidgeb05"])
    wide["tmp_birth_month_child_5"] = object_to_int(
        raw_data["kidmon05"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_6"] = object_to_int(raw_data["kidpnr06"])
    wide["tmp_birth_year_child_6"] = object_to_int(raw_data["kidgeb06"])
    wide["tmp_birth_month_child_6"] = object_to_int(
        raw_data["kidmon06"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_7"] = object_to_int(raw_data["kidpnr07"])
    wide["tmp_birth_year_child_7"] = object_to_int(raw_data["kidgeb07"])
    wide["tmp_birth_month_child_7"] = object_to_int(
        raw_data["kidmon07"], renaming=month_mapping.de
    )

    wide["tmp_p_id_child_8"] = object_to_int(raw_data["kidpnr08"])
    wide["tmp_birth_year_child_8"] = object_to_int(raw_data["kidgeb08"])
    wide["tmp_birth_month_child_8"] = object_to_int(
        raw_data["kidmon08"], renaming=month_mapping.de
    )
    wide["tmp_p_id_child_9"] = object_to_int(raw_data["kidpnr09"])
    wide["tmp_birth_year_child_9"] = object_to_int(raw_data["kidgeb09"])
    wide["tmp_birth_month_child_9"] = object_to_int(
        raw_data["kidmon09"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_10"] = object_to_int(raw_data["kidgeb10"])
    wide["tmp_birth_month_child_10"] = object_to_int(
        raw_data["kidmon10"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_11"] = object_to_int(raw_data["kidgeb11"])
    wide["tmp_birth_month_child_11"] = object_to_int(
        raw_data["kidmon11"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_12"] = object_to_int(raw_data["kidgeb12"])
    wide["tmp_birth_month_child_12"] = object_to_int(
        raw_data["kidmon12"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_13"] = object_to_int(raw_data["kidgeb13"])
    wide["tmp_birth_month_child_13"] = object_to_int(
        raw_data["kidmon13"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_14"] = object_to_int(raw_data["kidgeb14"])
    wide["tmp_birth_month_child_14"] = object_to_int(
        raw_data["kidmon14"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_15"] = object_to_int(raw_data["kidgeb15"])
    wide["tmp_birth_month_child_15"] = object_to_int(
        raw_data["kidmon15"], renaming=month_mapping.de
    )
    wide["tmp_birth_year_child_16"] = object_to_int(raw_data["kidgeb16"])
    wide["tmp_birth_month_child_16"] = object_to_int(
        raw_data["kidmon16"], renaming=month_mapping.de
    )

    # Transforming the wide data to long format
    prev_wide_variables = [
        "tmp_birth_year_child",
        "tmp_p_id_child",
        "tmp_birth_month_child",
    ]
    tmp_long = drop_unlisted_children(
        pd.wide_to_long(
            wide,
            stubnames=prev_wide_variables,
            i=["hh_id_original", "p_id"],
            j="tmp_child_number",
            sep="_",
        ).reset_index(),
        child_variables=prev_wide_variables,
    )

    long = pd.DataFrame()
    long["hh_id_original"] = tmp_long["hh_id_original"]
    long["p_id"] = tmp_long["p_id"]
    long["number_of_children"] = tmp_long["tmp_number_of_children"]
    long["child_number"] = apply_smallest_int_dtype(tmp_long["tmp_child_number"])
    long["p_id_child"] = tmp_long["tmp_p_id_child"]
    long["birth_year_child"] = tmp_long["tmp_birth_year_child"]
    long["birth_month_child"] = tmp_long["tmp_birth_month_child"]

    return long


def drop_unlisted_children(
    long: pd.DataFrame, child_variables: list[str]
) -> pd.DataFrame:
    """Drop the enumeration slots without a child.

    A person with two children keeps two rows. A person who lists no child, the
    childless among them, keeps one row with the child variables and the child
    number missing, so that their number of children survives.

    Args:
        long: The enumeration slots, one row per person and potential child.
        child_variables: The variables describing a child.

    Returns:
        One row per listed child, and one per person without a listed child.
    """
    listed = long[child_variables].notna().any(axis=1)
    person = [long["hh_id_original"], long["p_id"]]
    without_listed_child = ~listed.groupby(person, dropna=False).transform("any")
    first_slot = long["tmp_child_number"] == long.groupby(person, dropna=False)[
        "tmp_child_number"
    ].transform("min")
    out = long.assign(
        tmp_child_number=long["tmp_child_number"].astype("Int64").where(listed)
    )
    return out.loc[listed | (without_listed_child & first_slot)].reset_index(drop=True)
