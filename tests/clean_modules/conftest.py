"""Shared fixtures for the cleaning-module tests."""

from collections.abc import Callable

import pandas as pd
import pytest

from soep_preparation.config import SRC
from soep_preparation.utilities.general import get_relevant_column_names


@pytest.fixture
def make_raw_data() -> Callable[..., pd.DataFrame]:
    """Build raw data for a module's `clean` from the columns it reads.

    Every column holds -2 ("does not apply") unless it is given explicitly.
    """

    def _make_raw_data(module: str, columns: dict[str, list]) -> pd.DataFrame:
        n_rows = len(next(iter(columns.values())))
        raw_data = pd.DataFrame(
            {
                column: [-2] * n_rows
                for column in get_relevant_column_names(
                    SRC / "clean_modules" / f"{module}.py"
                )
            },
            dtype="object",
        )
        for column, values in columns.items():
            raw_data[column] = pd.Series(values, dtype="object")
        return raw_data

    return _make_raw_data
