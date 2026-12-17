import calendar

import pandas as pd
import pytest
from pysdmx.model import DataType

from tidysdmx.validation import (
    validate_codelist_ids,
    validate_columns,
    validate_dataset_local,
    validate_duplicates,
    validate_mandatory_columns,
    validate_no_missing_values,
    validate_time_periods,
)


class TestValidateNoMissingValues:
    def test_no_missing(self):
        """Pass when no mandatory values are missing."""
        df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
        validate_no_missing_values(df, mandatory_columns=["col1", "col2"])

    def test_missing_in_one_column(self):
        """Raise when one mandatory column has a null."""
        df = pd.DataFrame({"col1": [1, 2, None], "col2": [4, 5, 6]})
        with pytest.raises(
            ValueError, match="row\\(s\\) with missing values in mandatory columns"
        ):
            validate_no_missing_values(df, mandatory_columns=["col1", "col2"])

    def test_missing_in_multiple_columns(self):
        """Raise when multiple mandatory columns have nulls."""
        df = pd.DataFrame({"col1": [1, None, 3], "col2": [None, 5, 6]})
        with pytest.raises(
            ValueError, match="row\\(s\\) with missing values in mandatory columns"
        ):
            validate_no_missing_values(df, mandatory_columns=["col1", "col2"])

    def test_extra_columns_with_nulls_ignored(self):
        """Pass when non-mandatory columns contain nulls."""
        df = pd.DataFrame(
            {"col1": [1, 2, 3], "col2": [4, 5, 6], "col3": [None, None, None]}
        )
        validate_no_missing_values(df, mandatory_columns=["col1", "col2"])


class TestValidateDuplicates:
    def test_no_duplicates(self):
        """Pass when no duplicate key combinations exist."""
        df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
        validate_duplicates(df, dim_comp=["col1", "col2"])

    def test_with_duplicates(self):
        """Raise when duplicate key combinations are found."""
        df = pd.DataFrame({"col1": [1, 2, 2], "col2": [4, 5, 5]})
        with pytest.raises(ValueError, match="duplicate rows"):
            validate_duplicates(df, dim_comp=["col1", "col2"])


class TestValidateMandatoryColumns:
    def test_all_present(self):
        """Pass when all mandatory columns are present."""
        df = pd.DataFrame({"col1": [1, 2, 3], "col2": [4, 5, 6]})
        validate_mandatory_columns(df, mandatory_columns=["col1", "col2"], sdmx_cols=[])

    def test_missing(self):
        """Raise when a mandatory column is absent."""
        df = pd.DataFrame({"col1": [1, 2, 3]})
        with pytest.raises(ValueError, match="Missing mandatory columns"):
            validate_mandatory_columns(
                df, mandatory_columns=["col1", "col2"], sdmx_cols=[]
            )

    def test_sdmx_cols_accepts_tuple(self):
        """A tuple of reference columns is accepted (issue #255)."""
        df = pd.DataFrame({"col1": [1], "REF": ["x"]})
        validate_mandatory_columns(df, mandatory_columns=["col1"], sdmx_cols=("REF",))


class TestValidateColumns:
    @pytest.mark.parametrize(
        ("df_columns", "valid_columns", "sdmx_cols"),
        [
            (
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
                ["COMP1", "COMP2"],
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
            ),
            (
                ["COMP1", "COMP2"],
                ["COMP1", "COMP2"],
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
            ),
            (
                ["COMP1", "STRUCTURE"],
                ["COMP1"],
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
            ),
        ],
    )
    def test_valid_columns_pass(self, df_columns, valid_columns, sdmx_cols):
        """Tests that validate_columns passes when all columns are valid."""
        df = pd.DataFrame(columns=df_columns)
        validate_columns(df, valid_columns=valid_columns, sdmx_cols=sdmx_cols)

    @pytest.mark.parametrize(
        ("df_columns", "valid_columns", "sdmx_cols", "invalid_col"),
        [
            (
                ["COMP1", "INVALID"],
                ["COMP1"],
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
                "INVALID",
            ),
            (
                ["STRUCTURE", "BAD_COL"],
                ["COMP1", "COMP2"],
                ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
                "BAD_COL",
            ),
        ],
    )
    def test_invalid_column_raises_value_error(
        self, df_columns, valid_columns, sdmx_cols, invalid_col
    ):
        """Tests that validate_columns raises ValueError for unexpected columns."""
        df = pd.DataFrame(columns=df_columns)
        with pytest.raises(ValueError) as exc_info:
            validate_columns(df, valid_columns=valid_columns, sdmx_cols=sdmx_cols)
        assert "Found unexpected columns" in str(exc_info.value)
        assert invalid_col in str(exc_info.value)

    def test_sdmx_cols_accepts_tuple(self):
        """A tuple of reference columns is accepted (issue #255)."""
        df = pd.DataFrame(columns=["COMP1", "STRUCTURE"])
        validate_columns(
            df, valid_columns=["COMP1"], sdmx_cols=("STRUCTURE", "STRUCTURE_ID")
        )

    def test_empty_dataframe_passes(self):
        """Tests that an empty DataFrame passes validation."""
        df = pd.DataFrame()
        validate_columns(
            df,
            valid_columns=["COMP1"],
            sdmx_cols=["STRUCTURE", "STRUCTURE_ID", "ACTION"],
        )

    def test_only_sdmx_columns_pass(self):
        """Tests that DataFrame with only SDMX columns passes validation."""
        df = pd.DataFrame(columns=["STRUCTURE", "STRUCTURE_ID"])
        validate_columns(
            df, valid_columns=[], sdmx_cols=["STRUCTURE", "STRUCTURE_ID", "ACTION"]
        )


class TestValidateCodelistIds:
    @pytest.fixture
    def sample_codelist_ids(self):
        """Fixture that returns a dictionary of allowed IDs for columns."""
        return {
            "col1": ["A1", "A2"],
            "col2": ["B1", "B2"],
        }

    def test_valid_values_pass(self, sample_codelist_ids):
        """Tests that DataFrame with valid values passes without error."""
        df = pd.DataFrame({"col1": ["A1", "A2"], "col2": ["B1", "B2"]})
        validate_codelist_ids(df, sample_codelist_ids)

    def test_invalid_value_raises_error(self, sample_codelist_ids):
        """Tests that invalid values raise ValueError."""
        df = pd.DataFrame({"col1": ["A1", "INVALID"], "col2": ["B1", "B2"]})
        with pytest.raises(ValueError, match="Invalid codelist values found"):
            validate_codelist_ids(df, sample_codelist_ids)

    def test_multiple_invalid_values(self, sample_codelist_ids):
        """Tests that invalid values across multiple columns are all reported."""
        df = pd.DataFrame(
            {"col1": ["INVALID1", "INVALID2"], "col2": ["INVALID3", "B2"]}
        )
        with pytest.raises(ValueError) as excinfo:
            validate_codelist_ids(df, sample_codelist_ids)
        msg = str(excinfo.value)
        assert "col1" in msg
        assert "col2" in msg

    def test_column_not_in_dataframe_is_ignored(self, sample_codelist_ids):
        """Tests that columns not present in DataFrame are ignored."""
        df = pd.DataFrame({"col1": ["A1", "A2"]})
        validate_codelist_ids(df, sample_codelist_ids)

    def test_empty_dataframe_passes(self, sample_codelist_ids):
        """Tests that an empty DataFrame passes without error."""
        df = pd.DataFrame(columns=["col1", "col2"])
        validate_codelist_ids(df, sample_codelist_ids)

    @pytest.mark.parametrize(
        ("df_values", "expected_error"),
        [
            ({"col1": ["A1", "WRONG"], "col2": ["B1", "B2"]}, "col1"),
            ({"col1": ["A1", "A2"], "col2": ["WRONG", "B2"]}, "col2"),
        ],
    )
    def test_parametrized_invalid_values(
        self, df_values, expected_error, sample_codelist_ids
    ):
        """Tests invalid values in different columns using parametrization."""
        df = pd.DataFrame(df_values)
        with pytest.raises(ValueError) as excinfo:
            validate_codelist_ids(df, sample_codelist_ids)
        assert expected_error in str(excinfo.value)


class TestValidateTimePeriods:
    @pytest.mark.parametrize(
        "value",
        [
            "2020",
            "2020-01",
            "2020-01-15",
            "2020-01-15T10:30:00",
            "2020-01-15T10:30:00Z",
            "2020-01-15T10:30:00.5+02:00",
            "2020-02-29T24:00:00",
            "2020-A1",
            "2020-S2",
            "2020-T3",
            "2020-Q4",
            "2020-M12",
            "2020-W53",
            "2020-D366",
            "2020-Q1Z",
            "2020-01-01/P1Y",
            "2020-01-01T00:00:00/P1DT12H",
            "2020-02-29/P1D",
        ],
    )
    def test_validate_time_periods_accepts_observational_time_period(self, value):
        """Every SDMX time-period form is a valid ObservationalTimePeriod."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize(
        "value",
        [
            "2020.0",
            "2020.5",
            "20201",
            "2020-1",
            "2020-00",
            "2020-13",
            "2020-01-32",
            "2020-A2",
            "2020-Q5",
            "2020-M13",
            "2020-W00",
            "2020-W54",
            "2020-D000",
            "2020-D367",
            "2020-01-01/",
            "FY2020",
            " 2020",
            "",
        ],
    )
    def test_validate_time_periods_rejects_invalid_observational_time_period(
        self, value
    ):
        """Values outside the SDMX time-period grammar are rejected."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        with pytest.raises(ValueError, match="not a valid ObservationalTimePeriod"):
            validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize(
        "value",
        [
            "2020-01-15T10:30:00+14:00",
            "2020-01-15T10:30:00-14:00",
            "2020-01-15T10:30:00+13:59",
            "2020-01-15+00:00",
            "2020+05:30",
            # A year-month at -05:00 and at -00:00, not the days 05 and 00.
            "2020-01-05:00",
            "2020-01-00:00",
            "2020-Q1-14:00",
            "2020-01-01+14:00/P1Y",
        ],
    )
    def test_validate_time_periods_accepts_offsets_within_14_hours(self, value):
        """A time-zone offset from -14:00 to +14:00 is valid on every form."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize(
        "value",
        [
            "2020-01-15T10:30:00+15:00",
            "2020-01-15T10:30:00+14:01",
            "2020-01-15T10:30:00-14:30",
            "2020-01-15T10:30:00+13:60",
            "2020-01-15T10:30:00+99:99",
            "2020-01-15+15:00",
            "2020-01+24:00",
            "2020+15:00",
            "2020-Q1+15:00",
            "2020-01-01+15:00/P1Y",
        ],
    )
    def test_validate_time_periods_rejects_offsets_beyond_14_hours(self, value):
        """SDMX's TimezoneType stops at 14:00, which takes no minutes."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        with pytest.raises(ValueError, match="not a valid ObservationalTimePeriod"):
            validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize(
        "value",
        [
            "2020-02-31",
            "2020-02-30",
            "2021-02-29",
            "1900-02-29",
            "2021-04-31",
            "2021-06-31",
            "2021-09-31",
            "2021-11-31",
            "2021-02-29T00:00:00",
            "2021-02-29Z",
            "2021-02-29/P1D",
            "2021-04-31T00:00:00/PT1H",
        ],
    )
    def test_validate_time_periods_rejects_dates_absent_from_the_calendar(self, value):
        """A well-formed date that does not exist is not a valid period."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        with pytest.raises(ValueError, match="not a valid ObservationalTimePeriod"):
            validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize("year", [2019, 2020])
    def test_validate_time_periods_accepts_every_day_of_a_year(self, year):
        """Every real date passes, in a common year and in a leap year."""
        days = pd.date_range(f"{year}-01-01", f"{year}-12-31").strftime("%Y-%m-%d")
        df = pd.DataFrame({"TIME_PERIOD": days})
        validate_time_periods(df, {"TIME_PERIOD": DataType.DATE})

    @pytest.mark.parametrize("year", [2019, 2020])
    def test_validate_time_periods_rejects_every_day_past_a_month_end(self, year):
        """Days up to 31 that the month does not have are all reported."""
        impossible = [
            f"{year}-{month:02d}-{day:02d}"
            for month in range(1, 13)
            for day in range(calendar.monthrange(year, month)[1] + 1, 32)
        ]
        df = pd.DataFrame({"TIME_PERIOD": impossible})
        with pytest.raises(ValueError, match="Invalid time periods found") as excinfo:
            validate_time_periods(df, {"TIME_PERIOD": DataType.DATE})
        reported = str(excinfo.value).count(f"is not a valid {DataType.DATE.value}")
        assert reported == len(impossible)

    def test_validate_time_periods_accepts_february_29_in_every_leap_year(self):
        """February 29 passes in each leap year from 0000 to 9999."""
        leap_days = [f"{y:04d}-02-29" for y in range(10000) if calendar.isleap(y)]
        df = pd.DataFrame({"TIME_PERIOD": leap_days})
        validate_time_periods(df, {"TIME_PERIOD": DataType.DATE})

    def test_validate_time_periods_rejects_february_29_in_every_common_year(self):
        """February 29 is reported in each common year, century years included."""
        common = [f"{y:04d}-02-29" for y in range(10000) if not calendar.isleap(y)]
        df = pd.DataFrame({"TIME_PERIOD": common})
        with pytest.raises(ValueError, match="Invalid time periods found") as excinfo:
            validate_time_periods(
                df, {"TIME_PERIOD": DataType.DATE}, max_errors=len(common)
            )
        reported = str(excinfo.value).count(f"is not a valid {DataType.DATE.value}")
        assert reported == len(common)

    def test_validate_time_periods_rejects_float_year_column(self):
        """A year column made float by a dropped NaN row prints as '2020.0'.

        Regression test for the production incident: such datasets passed
        validate_dataset_local and were written out with decimal periods.
        """
        df = pd.DataFrame({"TIME_PERIOD": [2019, 2020, None]}).dropna()
        with pytest.raises(ValueError, match=r"'TIME_PERIOD': 2019\.0"):
            validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    def test_validate_time_periods_accepts_integer_year_column(self):
        """An int64 year column prints as '2020', a valid period."""
        df = pd.DataFrame({"TIME_PERIOD": [2019, 2020]})
        validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    def test_validate_time_periods_skips_missing_values(self):
        """Nulls are left to validate_no_missing_values, not reported here."""
        df = pd.DataFrame({"TIME_PERIOD": ["2020", None]})
        validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    @pytest.mark.parametrize(
        ("dtype", "value"),
        [
            (DataType.YEAR, "2020"),
            (DataType.YEAR_MONTH, "2020-01"),
            (DataType.DATE, "2020-01-15"),
            (DataType.DATE_TIME, "2020-01-15T10:30:00"),
            (DataType.GREGORIAN_TIME_PERIOD, "2020-01"),
            (DataType.BASIC_TIME_PERIOD, "2020-01-15T10:30:00"),
            (DataType.REP_YEAR, "2020-A1"),
            (DataType.REP_SEMESTER, "2020-S1"),
            (DataType.REP_TRIMESTER, "2020-T1"),
            (DataType.REP_QUARTER, "2020-Q1"),
            (DataType.REP_MONTH, "2020-M01"),
            (DataType.REP_WEEK, "2020-W01"),
            (DataType.REP_DAY, "2020-D001"),
            (DataType.REP_TIME_PERIOD, "2020-Q1"),
            (DataType.STD_TIME_PERIOD, "2020-Q1"),
            (DataType.TIME_RANGE, "2020-01-01/P3M"),
        ],
    )
    def test_validate_time_periods_accepts_each_time_type(self, dtype, value):
        """Each time-period data type accepts a value of its own form."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        validate_time_periods(df, {"TIME_PERIOD": dtype})

    @pytest.mark.parametrize(
        ("dtype", "value"),
        [
            (DataType.YEAR, "2020-01"),
            (DataType.YEAR_MONTH, "2020"),
            (DataType.DATE, "2020-01"),
            (DataType.DATE_TIME, "2020-01-15"),
            (DataType.GREGORIAN_TIME_PERIOD, "2020-Q1"),
            (DataType.REP_QUARTER, "2020-M01"),
            (DataType.REP_TIME_PERIOD, "2020"),
            (DataType.STD_TIME_PERIOD, "2020-01-01/P1Y"),
            (DataType.TIME_RANGE, "2020"),
        ],
    )
    def test_validate_time_periods_enforces_the_declared_type(self, dtype, value):
        """A value valid for another time type is rejected for this one."""
        df = pd.DataFrame({"TIME_PERIOD": [value]})
        with pytest.raises(ValueError, match=f"not a valid {dtype.value}"):
            validate_time_periods(df, {"TIME_PERIOD": dtype})

    def test_validate_time_periods_ignores_non_time_types(self):
        """Components typed as anything but a time period are not checked."""
        df = pd.DataFrame({"OBS_VALUE": ["anything"]})
        validate_time_periods(df, {"OBS_VALUE": DataType.STRING})

    def test_validate_time_periods_ignores_absent_column(self):
        """A time-period column missing from the DataFrame is skipped."""
        df = pd.DataFrame({"OTHER": ["x"]})
        validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD})

    def test_validate_time_periods_caps_reported_values(self):
        """Only max_errors values are listed; the rest are counted."""
        df = pd.DataFrame({"TIME_PERIOD": ["bad1", "bad2", "bad3"]})
        with pytest.raises(ValueError, match=r"and 1 more \(max_errors=2\)"):
            validate_time_periods(df, {"TIME_PERIOD": DataType.PERIOD}, max_errors=2)


class TestValidateDatasetLocal:
    # Existing tests pass a precomputed ``valid`` dict via fixture. That path
    # is deprecated (see #218 follow-up) and emits FutureWarning. Suppress it
    # at the class level so the legacy assertions stay focused on validation
    # output. Tests that specifically assert the warning override this with
    # ``pytest.warns``.
    pytestmark = pytest.mark.filterwarnings("ignore::FutureWarning")

    @pytest.fixture
    def valid_info(self):
        """Fixture providing a mock valid dictionary for validation."""
        return {
            "valid_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA", "INDICATOR"],
            "mandatory_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "codelist_ids": {
                "AREA": ["COL", "SWZ"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE", "RES_MALE_TOT_FTE"],
            },
            "dim_comp": ["TIME_PERIOD", "AREA"],
            "sdmx_cols": ["STRUCTURE", "STRUCTURE_ID", "ACTION"],
        }

    def test_valid_dataset_returns_empty_df(self, valid_info):
        """Tests that a fully valid dataset returns an empty DataFrame."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020", "2021"],
                "OBS_VALUE": [100, 200],
                "AREA": ["COL", "SWZ"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE", "RES_MALE_TOT_FTE"],
                "STRUCTURE": ["X", "X"],
                "STRUCTURE_ID": ["Y", "Y"],
                "ACTION": ["A", "A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_unexpected_column_error(self, valid_info):
        """Tests that unexpected columns produce one error row per column."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE"],
                "EXTRA_COL": ["oops"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        col_errors = result[result["Validation"] == "columns"]
        assert not col_errors.empty
        assert any(
            "Unexpected column: 'EXTRA_COL'" in e for e in col_errors["Error"].values
        )

    def test_missing_mandatory_columns_error(self, valid_info):
        """Tests that missing mandatory columns produce an error record."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                # Missing AREA
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        assert "mandatory_columns" in result["Validation"].values
        assert "Missing mandatory columns" in result["Error"].iloc[0]

    def test_invalid_codelist_values_error(self, valid_info):
        """Tests that invalid codelist values produce error rows."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["INVALID"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE"],
                "STRUCTURE": ["X"],
                "STRUCTURE_ID": ["Y"],
                "ACTION": ["A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        codelist_errors = result[result["Validation"] == "codelist_ids"]
        assert not codelist_errors.empty
        assert any("'AREA': INVALID" in e for e in codelist_errors["Error"].values)
        assert len(codelist_errors) == 1

    def test_duplicate_rows_error(self, valid_info):
        """Tests that duplicate rows produce an error record."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020", "2020"],
                "OBS_VALUE": [100, 200],
                "AREA": ["COL", "COL"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE", "RES_FEMALE_TOT_FTE"],
                "STRUCTURE": ["X", "X"],
                "STRUCTURE_ID": ["Y", "Y"],
                "ACTION": ["A", "A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        dup_errors = result[result["Validation"] == "duplicates"]
        assert not dup_errors.empty
        assert any("duplicate rows" in e for e in dup_errors["Error"].values)

    def test_missing_values_error(self, valid_info):
        """Tests that missing values in mandatory columns produce an error record."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020", None],
                "OBS_VALUE": [100, 200],
                "AREA": ["COL", "SWZ"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE", "RES_MALE_TOT_FTE"],
                "STRUCTURE": ["X", "X"],
                "STRUCTURE_ID": ["Y", "Y"],
                "ACTION": ["A", "A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        mv_errors = result[result["Validation"] == "missing_values"]
        assert not mv_errors.empty
        assert any(
            "missing values in mandatory columns" in e
            for e in mv_errors["Error"].values
        )

    def test_multiple_codelist_violations_produce_multiple_rows(self, valid_info):
        """Tests that violations in two columns produce two separate rows."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["BAD_AREA"],
                "INDICATOR": ["BAD_INDICATOR"],
                "STRUCTURE": ["X"],
                "STRUCTURE_ID": ["Y"],
                "ACTION": ["A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        codelist_errors = result[result["Validation"] == "codelist_ids"]
        assert len(codelist_errors) == 2
        error_msgs = codelist_errors["Error"].tolist()
        assert any("'AREA': BAD_AREA" in m for m in error_msgs)
        assert any("'INDICATOR': BAD_INDICATOR" in m for m in error_msgs)

    def test_multiple_unexpected_columns_produce_multiple_rows(self, valid_info):
        """Tests that two unexpected columns produce two separate rows."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE"],
                "EXTRA1": ["x"],
                "EXTRA2": ["y"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        col_errors = result[result["Validation"] == "columns"]
        assert len(col_errors) == 2
        error_msgs = col_errors["Error"].tolist()
        assert any("'EXTRA1'" in m for m in error_msgs)
        assert any("'EXTRA2'" in m for m in error_msgs)

    def test_raises_error_if_no_schema_or_valid(self):
        """Tests that ValueError is raised if neither schema nor valid is provided."""
        df = pd.DataFrame({"TIME_PERIOD": ["2020"]})
        with pytest.raises(ValueError):
            validate_dataset_local(df)

    def test_dataflow_schema_accepts_structure_columns(self, sdmx_schema):
        """Dataflow-context schema accepts the standard SDMX reference columns.

        Regression test for issue #255: validation must not flag STRUCTURE /
        STRUCTURE_ID / ACTION as unexpected or report other reference columns
        as missing when the schema's context is ``dataflow``.
        """
        df = pd.DataFrame(
            {
                "INDICATOR": ["IND1", "IND3"],
                "TIME_PERIOD": ["2020", "2021"],
                "SEX": ["F", "M"],
                "OBS_VALUE": [100, 200],
                "STRUCTURE": ["dataflow", "dataflow"],
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)", "tidysdmx:tx1(1.0)"],
                "ACTION": ["I", "I"],
            }
        )
        result = validate_dataset_local(df, schema=sdmx_schema)
        assert isinstance(result, pd.DataFrame)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_sdmx_cols_accepts_tuple(self, sdmx_schema):
        """A tuple of reference columns is accepted (issue #255)."""
        df = pd.DataFrame(
            {
                "INDICATOR": ["IND1"],
                "TIME_PERIOD": ["2020"],
                "SEX": ["F"],
                "OBS_VALUE": [100],
                "STRUCTURE": ["dataflow"],
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(
            df,
            schema=sdmx_schema,
            sdmx_cols=("STRUCTURE", "STRUCTURE_ID", "ACTION"),
        )
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_explicit_sdmx_cols_overrides_inference(self, sdmx_schema):
        """Caller-provided sdmx_cols win over schema-inferred ones.

        Datasets carrying non-standard reference columns (e.g. DATAFLOW /
        DATAFLOW_ID, as in issue #218) can still be validated by passing
        those columns explicitly.
        """
        df = pd.DataFrame(
            {
                "INDICATOR": ["IND1"],
                "TIME_PERIOD": ["2020"],
                "SEX": ["F"],
                "OBS_VALUE": [100],
                "DATAFLOW": ["dataflow"],
                "DATAFLOW_ID": ["tidysdmx:tx1(1.0)"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(
            df,
            schema=sdmx_schema,
            sdmx_cols=["DATAFLOW", "DATAFLOW_ID", "ACTION"],
        )
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_stale_valid_dict_with_context_cols_normalized(self):
        """`valid` dicts cached under <=0.9.0 with DATAFLOW columns are normalized.

        Regression test for the PR #257 review: a stale cached dict must not
        resurrect the context-specific reference columns fixed in #255.
        """
        stale_valid = {
            "valid_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "mandatory_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "codelist_ids": {},
            "dim_comp": ["TIME_PERIOD", "AREA"],
            "sdmx_cols": ["DATAFLOW", "DATAFLOW_ID", "ACTION"],
        }
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "STRUCTURE": ["dataflow"],
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(df, valid=stale_valid)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_valid_dict_with_custom_sdmx_cols_respected(self):
        """Non-legacy custom sdmx_cols in a `valid` dict are still honored."""
        custom_valid = {
            "valid_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "mandatory_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "codelist_ids": {},
            "dim_comp": ["TIME_PERIOD", "AREA"],
            "sdmx_cols": ["REF_COL"],
        }
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "REF_COL": ["x"],
            }
        )
        result = validate_dataset_local(df, valid=custom_valid)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_schema_overrides_stale_valid_sdmx_cols(self, sdmx_schema):
        """When both schema and valid are passed, schema.context wins."""
        stale_valid = {
            "valid_comp": ["INDICATOR", "TIME_PERIOD", "SEX", "OBS_VALUE"],
            "mandatory_comp": ["INDICATOR", "TIME_PERIOD", "SEX"],
            "codelist_ids": {},
            "dim_comp": ["INDICATOR", "TIME_PERIOD", "SEX"],
            "sdmx_cols": ["DATAFLOW", "DATAFLOW_ID", "ACTION"],
        }
        df = pd.DataFrame(
            {
                "INDICATOR": ["IND1"],
                "TIME_PERIOD": ["2020"],
                "SEX": ["F"],
                "OBS_VALUE": [100],
                "STRUCTURE": ["dataflow"],
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(df, schema=sdmx_schema, valid=stale_valid)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_legacy_valid_dict_without_sdmx_cols_uses_default(self):
        """Legacy `valid` dicts missing `sdmx_cols` fall back to STRUCTURE."""
        legacy_valid = {
            "valid_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "mandatory_comp": ["TIME_PERIOD", "OBS_VALUE", "AREA"],
            "codelist_ids": {},
            "dim_comp": ["TIME_PERIOD", "AREA"],
        }
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "STRUCTURE": ["datastructure"],
                "STRUCTURE_ID": ["X"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(df, valid=legacy_valid)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_legacy_valid_dict_with_schema_uses_schema_context(self, sdmx_schema):
        """Legacy `valid` + schema infers reference columns from schema.context."""
        legacy_valid = {
            "valid_comp": ["INDICATOR", "TIME_PERIOD", "SEX", "OBS_VALUE"],
            "mandatory_comp": ["INDICATOR", "TIME_PERIOD", "SEX"],
            "codelist_ids": {},
            "dim_comp": ["INDICATOR", "TIME_PERIOD", "SEX"],
        }
        df = pd.DataFrame(
            {
                "INDICATOR": ["IND1"],
                "TIME_PERIOD": ["2020"],
                "SEX": ["F"],
                "OBS_VALUE": [100],
                "STRUCTURE": ["dataflow"],
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)"],
                "ACTION": ["I"],
            }
        )
        result = validate_dataset_local(df, schema=sdmx_schema, valid=legacy_valid)
        assert result.empty, f"Expected no errors, got:\n{result}"

    @pytest.mark.filterwarnings("default::FutureWarning")
    def test_passing_valid_emits_deprecation_warning(self, valid_info):
        """The `valid` argument is deprecated and must emit FutureWarning."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE"],
                "STRUCTURE": ["X"],
                "STRUCTURE_ID": ["Y"],
                "ACTION": ["A"],
            }
        )
        with pytest.warns(FutureWarning, match="`valid` argument"):
            validate_dataset_local(df, valid=valid_info)

    @staticmethod
    def _tx1_frame(time_periods: list[object]) -> pd.DataFrame:
        """A dataset for the ``sdmx_schema`` fixture with the given periods."""
        n = len(time_periods)
        return pd.DataFrame(
            {
                "INDICATOR": ["IND1"] * n,
                "TIME_PERIOD": time_periods,
                "SEX": [f"S{i}" for i in range(n)],
                "OBS_VALUE": [100] * n,
                "STRUCTURE": ["dataflow"] * n,
                "STRUCTURE_ID": ["tidysdmx:tx1(1.0)"] * n,
                "ACTION": ["I"] * n,
            }
        )

    def test_float_time_period_is_reported(self, sdmx_schema):
        """A float year column fails validation instead of passing silently.

        Regression test for the production incident: a NaN row made the year
        column float64, the row was dropped, and the remaining '2019.0' /
        '2020.0' periods passed validation.
        """
        df = self._tx1_frame([2019, 2020, None]).dropna(subset=["TIME_PERIOD"])
        result = validate_dataset_local(df, schema=sdmx_schema)
        assert result.to_dict("records") == [
            {
                "Validation": "time_period",
                "Error": "'TIME_PERIOD': 2019.0 is not a valid ObservationalTimePeriod",
            },
            {
                "Validation": "time_period",
                "Error": "'TIME_PERIOD': 2020.0 is not a valid ObservationalTimePeriod",
            },
        ]

    def test_valid_time_periods_produce_no_errors(self, sdmx_schema):
        """SDMX-formatted periods of mixed forms pass."""
        df = self._tx1_frame(["2020", "2020-Q1", "2020-01"])
        result = validate_dataset_local(df, schema=sdmx_schema)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_missing_time_period_reported_only_as_missing_value(self, sdmx_schema):
        """A null period is a missing value, not also a time_period error."""
        df = self._tx1_frame(["2020", None])
        result = validate_dataset_local(df, schema=sdmx_schema)
        assert result["Validation"].tolist() == ["missing_values"]

    def test_time_period_errors_capped_with_note(self, sdmx_schema):
        """Past max_errors, the remaining invalid periods are counted."""
        df = self._tx1_frame(["bad1", "bad2", "bad3"])
        result = validate_dataset_local(df, schema=sdmx_schema, max_errors=2)
        errors = result.loc[result["Validation"] == "time_period", "Error"]
        assert errors.tolist()[-1] == "… and 1 more (max_errors=2)"

    def test_legacy_valid_dict_without_uncoded_dtypes_skips_time_check(
        self, valid_info
    ):
        """A `valid` dict cached before uncoded_dtypes existed still works."""
        df = pd.DataFrame(
            {
                "TIME_PERIOD": ["2020.0"],
                "OBS_VALUE": [100],
                "AREA": ["COL"],
                "INDICATOR": ["RES_FEMALE_TOT_FTE"],
                "STRUCTURE": ["X"],
                "STRUCTURE_ID": ["Y"],
                "ACTION": ["A"],
            }
        )
        result = validate_dataset_local(df, valid=valid_info)
        assert result.empty, f"Expected no errors, got:\n{result}"

    def test_malformed_uncoded_dtypes_in_valid_raises(self, valid_info):
        """A `valid` dict whose uncoded_dtypes is not a dict is rejected."""
        df = pd.DataFrame({"TIME_PERIOD": ["2020"]})
        bad_valid = {**valid_info, "uncoded_dtypes": ["TIME_PERIOD"]}
        with pytest.raises(TypeError, match="'uncoded_dtypes' must be a dict"):
            validate_dataset_local(df, valid=bad_valid)
