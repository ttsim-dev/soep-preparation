"""Clean and convert SOEP pkal variables to appropriate data types."""

import numpy as np
import pandas as pd

from soep_preparation.utilities.data_manipulator import (
    apply_smallest_int_dtype,
    combined_categorical,
    object_to_bool_categorical,
    object_to_int,
    object_to_str_categorical,
    replace_not_applicable_answer,
)


def _mutterschaftsgeld_anzahl_monate(
    monate: pd.Series,
    bezug: pd.Series,
) -> pd.Series:
    sr = pd.Series(
        np.maximum(
            (object_to_int(monate) - 3),
            0,
        ),
    )
    return apply_smallest_int_dtype(sr.where(bezug != 0, 0))


def _number_of_months_employed(
    data: pd.DataFrame,
) -> pd.Series:
    months = range(1, 13)
    kinds = ("full_time", "part_time", "minijob")

    # Per-month: employed if any of the types has a category in [0,1]
    employed_per_month = [
        data[f"full_time_employed_month_{month:02d}"].cat.codes.between(0, 1)
        | data[f"part_time_employed_month_{month:02d}"].cat.codes.between(0, 1)
        | data[f"minijob_employed_month_{month:02d}"].cat.codes.between(0, 1)
        for month in months
    ]
    employed = pd.concat(employed_per_month, axis=1)

    # Compute per-month non-missingness
    nonmissing = pd.concat(
        [
            data[[f"{kind}_employed_month_{month:02d}" for kind in kinds]]
            .notna()
            .any(axis=1)
            for month in months
        ],
        axis=1,
    )

    # Mask employed months where all 3 types were NA
    employed_masked = employed.where(nonmissing, pd.NA)

    # Mask full-row NA
    valid_rows = nonmissing.any(axis=1)

    return apply_smallest_int_dtype(
        employed_masked.sum(axis=1).where(valid_rows, pd.NA)
    )


def _clean_pension_receipt_or_retirement_month(series: pd.Series) -> pd.Series:
    return object_to_bool_categorical(
        series=series,
        renaming={"[1] genannt": True},
        ordered=True,
    )


def _combine_versions_employed_m(
    data_v1: pd.Series,
    renaming_v1: dict,
    data_v2: pd.Series,
    renaming_v2: dict,
) -> pd.Series:
    version_1 = object_to_str_categorical(
        series=data_v1,
        renaming=renaming_v1,
    )
    version_2 = object_to_str_categorical(
        series=data_v2,
        renaming=renaming_v2,
    )
    return combined_categorical(
        series_1=version_1,
        series_2=version_2,
        ordered=False,
    )


def clean(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Create cleaned variables from the pkal module.

    Args:
        raw_data: The raw pkal data.

    Returns:
        The processed pkal data.
    """
    out = pd.DataFrame()

    out["p_id"] = apply_smallest_int_dtype(raw_data["pid"])
    out["hh_id"] = apply_smallest_int_dtype(raw_data["hid"])
    out["hh_id_original"] = apply_smallest_int_dtype(raw_data["cid"])
    out["survey_year"] = apply_smallest_int_dtype(raw_data["syear"])

    # individual status previous calendar year
    out["unemployed_number_of_months"] = object_to_int(
        replace_not_applicable_answer(series=raw_data["kal1d02"], value=0)
    )
    out["early_retirement_number_of_months"] = object_to_int(
        replace_not_applicable_answer(series=raw_data["kal1e02"], value=0)
    )
    out["unemployment_benefits_number_of_months"] = object_to_int(
        replace_not_applicable_answer(series=raw_data["kal2f02"], value=0)
    )
    out["mutterschaftsgeld_received_pkal"] = object_to_bool_categorical(
        series=raw_data["kal2j01"],
        renaming={"[2] Nein": False, "[1] genannt": True, "[1] Ja": True},
        ordered=True,
    )
    out["mutterschaftsgeld_number_of_months"] = _mutterschaftsgeld_anzahl_monate(
        monate=raw_data["kal2j02"],
        bezug=out["mutterschaftsgeld_received_pkal"],
    )

    # the first full time employment variables includes the timeframe 1984 until 1997,
    # the second the timeframe 1998 until 2022
    # individual employment status by month
    # Month 1 - Jan
    out["full_time_employed_month_01"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a001_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a001_v2"],
        renaming_v2={
            "[1] Jan Vollzeit erwerbst.": "Full-time employed",
            "[8] Jan Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_01"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b001_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b001_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_01"] = object_to_str_categorical(
        series=raw_data["kal1n001"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 2 - Feb
    out["full_time_employed_month_02"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a002_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a002_v2"],
        renaming_v2={
            "[1] Feb Vollzeit erwerbst.": "Full-time employed",
            "[8] Feb Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_02"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b002_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b002_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_02"] = object_to_str_categorical(
        raw_data["kal1n002"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["full_time_employed_month_03"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a003_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a003_v2"],
        renaming_v2={
            "[1] Mar Vollzeit erwerbst.": "Full-time employed",
            "[8] Mar Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_03"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b003_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b003_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_03"] = object_to_str_categorical(
        raw_data["kal1n003"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 4 - Apr
    out["full_time_employed_month_04"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a004_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a004_v2"],
        renaming_v2={
            "[1] Apr Vollzeit erwerbst.": "Full-time employed",
            "[8] Apr Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_04"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b004_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b004_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_04"] = object_to_str_categorical(
        raw_data["kal1n004"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 5 - Mai
    out["full_time_employed_month_05"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a005_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a005_v2"],
        renaming_v2={
            "[1] Mai Vollzeit erwerbst.": "Full-time employed",
            "[8] Mai Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_05"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b005_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b005_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_05"] = object_to_str_categorical(
        raw_data["kal1n005"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 6 - Jun
    out["full_time_employed_month_06"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a006_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a006_v2"],
        renaming_v2={
            "[1] Jun Vollzeit erwerbst.": "Full-time employed",
            "[8] Jun Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_06"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b006_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b006_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_06"] = object_to_str_categorical(
        raw_data["kal1n006"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 7 - Jul
    out["full_time_employed_month_07"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a007_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a007_v2"],
        renaming_v2={
            "[1] Jul Vollzeit erwerbst.": "Full-time employed",
            "[8] Jul Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_07"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b007_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b007_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_07"] = object_to_str_categorical(
        raw_data["kal1n007"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 8 - Aug
    out["full_time_employed_month_08"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a008_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a008_v2"],
        renaming_v2={
            "[1] Aug Vollzeit erwerbst.": "Full-time employed",
            "[8] Aug Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_08"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b008_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b008_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_08"] = object_to_str_categorical(
        raw_data["kal1n008"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 9 - Sep
    out["full_time_employed_month_09"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a009_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a009_v2"],
        renaming_v2={
            "[1] Sep Vollzeit erwerbst.": "Full-time employed",
            "[8] Sep Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_09"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b009_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b009_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_09"] = object_to_str_categorical(
        raw_data["kal1n009"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 10 - Okt
    out["full_time_employed_month_10"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a010_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a010_v2"],
        renaming_v2={
            "[1] Okt Vollzeit erwerbst.": "Full-time employed",
            "[8] Okt Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_10"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b010_v1"],
        # V42 labels October "[1] Ja" while the other months keep "[1] genannt".
        renaming_v1={
            "[1] genannt": "Part-time employed",
            "[1] Ja": "Part-time employed",
        },
        data_v2=raw_data["kal1b010_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_10"] = object_to_str_categorical(
        raw_data["kal1n010"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 11 - Nov
    out["full_time_employed_month_11"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a011_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a011_v2"],
        renaming_v2={
            "[1] Nov Vollzeit erwerbst.": "Full-time employed",
            "[8] Nov Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_11"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b011_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b011_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_11"] = object_to_str_categorical(
        raw_data["kal1n011"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    # Month 12 - Dez
    out["full_time_employed_month_12"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1a012_v1"],
        renaming_v1={"[1] Ja": "Full-time employed"},
        data_v2=raw_data["kal1a012_v2"],
        renaming_v2={
            "[1] Dez Vollzeit erwerbst.": "Full-time employed",
            "[8] Dez Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )
    out["part_time_employed_month_12"] = _combine_versions_employed_m(
        data_v1=raw_data["kal1b012_v1"],
        renaming_v1={"[1] genannt": "Part-time employed"},
        data_v2=raw_data["kal1b012_v2"],
        renaming_v2={
            "[1] genannt": "Part-time employed",
            "[8] Werkstatt für Behinderte": "Werkstatt für behinderte Menschen",
        },
    )
    out["minijob_employed_month_12"] = object_to_str_categorical(
        raw_data["kal1n012"],
        renaming={
            "[1] genannt": "Minijob employed",
            "[8] Werkstatt fuer behinderte Menschen": "Werkstatt für behinderte Menschen",  # noqa: E501
        },
    )

    out["number_of_months_employed"] = _number_of_months_employed(out)
    out["employed_in_at_least_one_month"] = out["number_of_months_employed"] > 0

    # Monthly retirement calendar of the previous year (raw SOEP label "Rente,
    # Pension, Vorruhestand Jan-Dez im Vorjahr", pkal kal1e001-kal1e012). The raw
    # item lumps statutory pension receipt (Rente), civil-servant pension (Pension),
    # and early retirement (Vorruhestand) into one flag, so the name spells out
    # `pension_receipt_or_retirement` rather than collapsing it to a single status.
    # REVIEW: combine_modules/pequiv_pkal.py uses this status as a fallback signal
    # for `first_pension_receipt_year`. It can flag early exit / Vorruhestand that is
    # not statutory pension claiming; whether it should feed "first statutory pension
    # receipt" at all is an open decision for the maintainer.
    # Read as explicit literals (not an f-string loop): the convert stage selects
    # which raw columns to load from the .dta by scanning this function for literal
    # string subscripts on raw_data, so a dynamic reference is silently dropped.
    out["pension_receipt_or_retirement_month_01"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e001"])
    )
    out["pension_receipt_or_retirement_month_02"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e002"])
    )
    out["pension_receipt_or_retirement_month_03"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e003"])
    )
    out["pension_receipt_or_retirement_month_04"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e004"])
    )
    out["pension_receipt_or_retirement_month_05"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e005"])
    )
    out["pension_receipt_or_retirement_month_06"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e006"])
    )
    out["pension_receipt_or_retirement_month_07"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e007"])
    )
    out["pension_receipt_or_retirement_month_08"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e008"])
    )
    out["pension_receipt_or_retirement_month_09"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e009"])
    )
    out["pension_receipt_or_retirement_month_10"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e010"])
    )
    out["pension_receipt_or_retirement_month_11"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e011"])
    )
    out["pension_receipt_or_retirement_month_12"] = (
        _clean_pension_receipt_or_retirement_month(raw_data["kal1e012"])
    )
    # Count retirement months from the twelve monthly indicators. Each is True for
    # a retirement month and NA otherwise (the `"[1] genannt"` renaming drops the
    # not-mentioned answers), so a not-mentioned / unanswered month counts as
    # not-in-retirement. The columns are listed here, not hidden behind a helper
    # taking the whole frame, so the count's provenance is visible at the caller.
    pension_receipt_or_retirement_months = (
        out[
            [
                "pension_receipt_or_retirement_month_01",
                "pension_receipt_or_retirement_month_02",
                "pension_receipt_or_retirement_month_03",
                "pension_receipt_or_retirement_month_04",
                "pension_receipt_or_retirement_month_05",
                "pension_receipt_or_retirement_month_06",
                "pension_receipt_or_retirement_month_07",
                "pension_receipt_or_retirement_month_08",
                "pension_receipt_or_retirement_month_09",
                "pension_receipt_or_retirement_month_10",
                "pension_receipt_or_retirement_month_11",
                "pension_receipt_or_retirement_month_12",
            ]
        ]
        .astype("boolean")
        .fillna(value=False)
    )
    out["number_of_months_pension_receipt_or_retirement"] = apply_smallest_int_dtype(
        pension_receipt_or_retirement_months.sum(axis=1)
    )
    out["pension_receipt_or_retirement_in_at_least_one_month"] = (
        out["number_of_months_pension_receipt_or_retirement"] > 0
    )

    return out
