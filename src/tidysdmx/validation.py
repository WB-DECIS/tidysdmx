"""Validate SDMX datasets against schemas and codelists."""

import re
import warnings

import pandas as pd
from pysdmx.model import DataType
from pysdmx.model.dataflow import Schema
from typeguard import typechecked

from .utils import extract_validation_info, sdmx_reference_cols_for

_DEFAULT_SDMX_COLS: tuple[str, ...] = ("STRUCTURE", "STRUCTURE_ID", "ACTION")


def _union(*patterns: str) -> str:
    """Join regex fragments into one group of alternatives, safe to concatenate."""
    return "(?:" + "|".join(f"(?:{pattern})" for pattern in patterns) + ")"


# Lexical forms of the SDMX time-period types, after the simple types of
# SDMXCommon.xsd (sdmx-twg/sdmx-ml v3.0.0). Each is matched against the whole
# value. As in that schema, a date must exist in the calendar (RangeValidMonthDayType,
# RangeValidLeapYearType) and a time-zone offset runs from -14:00 to +14:00
# (TimezoneType). A reporting week or day is not checked against its year's length,
# which depends on the reporting year start day.
_TZ: str = r"(?:Z|[+-](?:(?:0\d|1[0-3]):[0-5]\d|14:00))?"
_YEAR: str = r"\d{4}"
_YEAR_MONTH: str = rf"{_YEAR}-(?:0[1-9]|1[0-2])"
# Divisible by 4 and not by 100, or divisible by 400.
_LEAP_YEAR: str = (
    r"(?:\d{2}(?:0[48]|[2468][048]|[13579][26])|(?:[02468][048]|[13579][26])00)"
)
_DATE: str = _union(
    rf"{_YEAR}-(?:0[13578]|1[02])-(?:0[1-9]|[12]\d|3[01])",
    rf"{_YEAR}-(?:0[469]|11)-(?:0[1-9]|[12]\d|30)",
    rf"{_YEAR}-02-(?:0[1-9]|1\d|2[0-8])",
    rf"{_LEAP_YEAR}-02-29",
)
_TIME: str = r"(?:(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?|24:00:00(?:\.0+)?)"
_DATE_TIME: str = rf"{_DATE}T{_TIME}"
# xs:duration with at least one component, and a time part only after a T.
_DURATION: str = (
    r"P(?=\d|T\d)(?:\d+Y)?(?:\d+M)?(?:\d+D)?"
    r"(?:T(?=\d)(?:\d+H)?(?:\d+M)?(?:\d+(?:\.\d+)?S)?)?"
)
_REPORTING_SUFFIXES: dict[DataType, str] = {
    DataType.REP_YEAR: r"A1",
    DataType.REP_SEMESTER: r"S[12]",
    DataType.REP_TRIMESTER: r"T[1-3]",
    DataType.REP_QUARTER: r"Q[1-4]",
    DataType.REP_MONTH: r"M(?:0[1-9]|1[0-2])",
    DataType.REP_WEEK: r"W(?:0[1-9]|[1-4]\d|5[0-3])",
    DataType.REP_DAY: r"D(?:00[1-9]|0[1-9]\d|[12]\d\d|3[0-5]\d|36[0-6])",
}
_REPORTING: dict[DataType, str] = {
    dtype: rf"{_YEAR}-{suffix}{_TZ}" for dtype, suffix in _REPORTING_SUFFIXES.items()
}
_GREGORIAN: str = _union(rf"{_YEAR}{_TZ}", rf"{_YEAR_MONTH}{_TZ}", rf"{_DATE}{_TZ}")
_BASIC: str = _union(_GREGORIAN, rf"{_DATE_TIME}{_TZ}")
_REPORTING_ANY: str = _union(*_REPORTING.values())
_STANDARD: str = _union(_BASIC, _REPORTING_ANY)
_TIME_RANGE: str = rf"{_union(_DATE, _DATE_TIME)}{_TZ}/{_DURATION}"

_TIME_PERIOD_PATTERNS: dict[DataType, re.Pattern[str]] = {
    dtype: re.compile(pattern, re.ASCII)
    for dtype, pattern in {
        DataType.YEAR: rf"{_YEAR}{_TZ}",
        DataType.YEAR_MONTH: rf"{_YEAR_MONTH}{_TZ}",
        DataType.DATE: rf"{_DATE}{_TZ}",
        DataType.DATE_TIME: rf"{_DATE_TIME}{_TZ}",
        DataType.GREGORIAN_TIME_PERIOD: _GREGORIAN,
        DataType.BASIC_TIME_PERIOD: _BASIC,
        **_REPORTING,
        DataType.REP_TIME_PERIOD: _REPORTING_ANY,
        DataType.STD_TIME_PERIOD: _STANDARD,
        DataType.TIME_RANGE: _TIME_RANGE,
        DataType.PERIOD: _union(_STANDARD, _TIME_RANGE),
    }.items()
}

# Context-specific reference columns produced by tidysdmx <= 0.9.0; `valid`
# dicts cached under those versions may still carry them.
_LEGACY_CONTEXT_SDMX_COLS: tuple[list[str], ...] = (
    ["DATAFLOW", "DATAFLOW_ID", "ACTION"],
    ["PROVISIONAGREEMENT", "PROVISION_AGREEMENT_ID", "ACTION"],
)


def _truncation_note(shown: int, total: int, max_errors: int) -> str:
    """Return a canonical suffix describing truncated error output.

    Args:
        shown: Number of items included in the message.
        total: Total number of items found.
        max_errors: The cap that was applied.

    Returns:
        ``" … and N more (max_errors=...)"`` when items were dropped,
        otherwise an empty string.
    """
    if total <= shown:
        return ""
    return f" … and {total - shown} more (max_errors={max_errors})"


def _get_unexpected_columns(
    df: pd.DataFrame,
    valid_columns: list[str],
    sdmx_cols: list[str],
) -> list[str]:
    """Return column names that are not in *valid_columns* or *sdmx_cols*.

    Args:
        df: The DataFrame whose columns are checked.
        valid_columns: Allowed component column names.
        sdmx_cols: Allowed SDMX reference column names.

    Returns:
        List of unexpected column names (preserving the order they appear in *df*).
    """
    allowed = set(valid_columns) | set(sdmx_cols)
    return [col for col in df.columns if col not in allowed]


def _get_codelist_violations(
    df: pd.DataFrame,
    codelist_ids: dict[str, list[str]],
    max_errors: int,
) -> list[tuple[str, str]]:
    """Return one ``(column, invalid_value)`` tuple per codelist violation.

    Args:
        df: The DataFrame to check.
        codelist_ids: Mapping of column name to list of allowed code IDs.
        max_errors: Maximum number of violations to return across all columns.

    Returns:
        List of ``(column_name, invalid_value_str)`` tuples, capped at *max_errors*.
    """
    violations: list[tuple[str, str]] = []
    for col, valid_ids in codelist_ids.items():
        if col not in df.columns or len(violations) >= max_errors:
            continue
        col_as_str = df[col].astype(str)
        valid_ids_set = {str(vid) for vid in valid_ids}
        invalid_values = col_as_str[~col_as_str.isin(valid_ids_set)].unique()
        for val in invalid_values:
            if len(violations) >= max_errors:
                break
            violations.append((col, val))
    return violations


def _get_time_period_violations(
    df: pd.DataFrame,
    dtypes: dict[str, DataType],
) -> list[tuple[str, str, DataType]]:
    """Return one ``(column, value, dtype)`` tuple per invalid time period.

    Each distinct non-null value is checked in its printed form, ``str(value)``,
    which is what pysdmx's writers emit: a float year ``2020.0`` is invalid even
    though the number is whole. Nulls are left to the missing-values check.

    Args:
        df: The DataFrame to check.
        dtypes: Mapping of column name to its SDMX data type. Columns whose
            type is not a time-period type, or that are absent from *df*, are
            skipped.

    Returns:
        Every violation, in column order and then in order of first occurrence.
    """
    violations: list[tuple[str, str, DataType]] = []
    for col, dtype in dtypes.items():
        pattern = _TIME_PERIOD_PATTERNS.get(dtype)
        if pattern is None or col not in df.columns:
            continue
        for value in df[col].dropna().unique():
            printed = str(value)
            if pattern.fullmatch(printed) is None:
                violations.append((col, printed, dtype))
    return violations


def _time_period_error(col: str, value: str, dtype: DataType) -> str:
    return f"'{col}': {value} is not a valid {dtype.value}"


@typechecked
def validate_dataset_local(  # noqa: C901 - sequential guard clauses, one per validation rule
    df: pd.DataFrame,
    schema: Schema | None = None,
    valid: dict[str, object] | None = None,
    sdmx_cols: list[str] | tuple[str, ...] | None = None,
    max_errors: int = 1000,
) -> pd.DataFrame:
    """Validate that a DataFrame is SDMX compliant and return a DataFrame of errors.

    Pass ``schema`` so validation info (including the expected SDMX reference
    columns) can be inferred. The ``valid`` parameter is retained as a
    deprecated shim for callers that previously cached the output of
    :func:`~tidysdmx.utils.extract_validation_info`.

    Each error is labelled with the check that found it: ``columns``
    (unexpected columns) and ``mandatory_columns`` always run; when every
    mandatory column is present, ``codelist_ids``, ``time_period``,
    ``duplicates`` and ``missing_values`` run too. ``time_period`` checks every
    uncoded component whose data type is an SDMX time period, such as
    ``ObservationalTimePeriod``, against that type's format, so a float year
    printed as ``2020.0`` is reported. A ``valid`` dict cached before
    ``uncoded_dtypes`` existed carries no data types, and skips that check.

    %seealso standardize_output, extract_validation_info

    Args:
        df: The DataFrame to be validated.
        schema: The schema object (optional if ``valid`` is provided).
        valid: **Deprecated.** Precomputed validation information returned by
            :func:`~tidysdmx.utils.extract_validation_info`. This argument
            will be removed in a future release; pass ``schema`` directly
            instead.
        sdmx_cols: SDMX reference columns expected in the dataset, as a
            list or tuple. When omitted, they resolve to the standard
            SDMX-CSV columns ``['STRUCTURE', 'STRUCTURE_ID', 'ACTION']``
            for every schema context; if only a ``valid`` dict is given,
            context-specific column sets cached under tidysdmx <= 0.9.0
            (e.g. ``['DATAFLOW', 'DATAFLOW_ID', 'ACTION']``) are likewise
            normalized to the standard columns.
        max_errors: Maximum number of individual errors to report per
            validation check. Defaults to ``1000``.

    Returns:
        A DataFrame containing validation errors. Each row is one error, with
        columns ``Validation`` (the check's label) and ``Error``.

    Raises:
        ValueError: If neither ``schema`` nor ``valid`` is provided.
        TypeError: If ``valid`` carries an ``uncoded_dtypes`` entry that is not
            a dict.
    """
    if valid is not None:
        warnings.warn(
            "The `valid` argument of validate_dataset_local is deprecated "
            "and will be removed in a future release. Pass `schema` instead.",
            FutureWarning,
            stacklevel=2,
        )

    if valid is None:
        if schema is None:
            raise ValueError("Either a schema or precomputed 'valid' must be provided.")
        valid = extract_validation_info(schema)

    uncoded_dtypes = valid.get("uncoded_dtypes", {})
    if not isinstance(uncoded_dtypes, dict):
        raise TypeError(
            "valid's 'uncoded_dtypes' must be a dict mapping component IDs to "
            f"DataType, got {type(uncoded_dtypes).__name__}."
        )

    if sdmx_cols is not None:
        sdmx_cols = list(sdmx_cols)
    elif schema is not None:
        # The schema is authoritative: ignore `valid["sdmx_cols"]`, which may
        # carry stale context-specific names cached under tidysdmx <= 0.9.0.
        sdmx_cols = sdmx_reference_cols_for(schema.context)
    else:
        # TODO(deprecated): fallbacks for callers passing only a cached
        # `valid` dict. Remove once the deprecated `valid` parameter itself
        # is dropped.
        inferred = valid.get("sdmx_cols")
        sdmx_cols = list(inferred) if inferred is not None else list(_DEFAULT_SDMX_COLS)
        if sdmx_cols in _LEGACY_CONTEXT_SDMX_COLS:
            sdmx_cols = list(_DEFAULT_SDMX_COLS)

    error_records: list[dict[str, str]] = []

    # Validate columns — one row per unexpected column
    unexpected = _get_unexpected_columns(df, valid["valid_comp"], sdmx_cols)
    capped_cols = unexpected[:max_errors]
    for col in capped_cols:
        error_records.append(
            {"Validation": "columns", "Error": f"Unexpected column: '{col}'"}
        )
    note = _truncation_note(len(capped_cols), len(unexpected), max_errors)
    if note:
        error_records.append({"Validation": "columns", "Error": note.strip()})

    # Check mandatory columns directly instead of catching ValueError
    required = set(valid["mandatory_comp"]) | set(sdmx_cols)
    missing = sorted(required - set(df.columns))
    if missing:
        error_records.append(
            {
                "Validation": "mandatory_columns",
                "Error": f"Missing mandatory columns: {missing}",
            }
        )

    # Only proceed with value-level checks if all mandatory columns are present
    if not missing:
        for col, val in _get_codelist_violations(df, valid["codelist_ids"], max_errors):
            error_records.append(
                {"Validation": "codelist_ids", "Error": f"'{col}': {val}"}
            )

        time_violations = _get_time_period_violations(df, uncoded_dtypes)
        shown_time = time_violations[:max_errors]
        for col, val, dtype in shown_time:
            error_records.append(
                {
                    "Validation": "time_period",
                    "Error": _time_period_error(col, val, dtype),
                }
            )
        note = _truncation_note(len(shown_time), len(time_violations), max_errors)
        if note:
            error_records.append({"Validation": "time_period", "Error": note.strip()})

        try:
            validate_duplicates(df, dim_comp=valid["dim_comp"], max_errors=max_errors)
        except ValueError as e:
            error_records.append({"Validation": "duplicates", "Error": str(e)})

        try:
            validate_no_missing_values(
                df,
                mandatory_columns=valid["mandatory_comp"],
                max_errors=max_errors,
            )
        except ValueError as e:
            error_records.append({"Validation": "missing_values", "Error": str(e)})

    return pd.DataFrame(error_records, columns=["Validation", "Error"])


@typechecked
def validate_columns(
    df: pd.DataFrame,
    valid_columns: list[str],
    sdmx_cols: list[str] | tuple[str, ...] | None = None,
    max_errors: int = 1000,
) -> None:
    """Validate that all DataFrame columns are valid components or SDMX references.

    Args:
        df: The DataFrame to validate.
        valid_columns: List of valid component names.
        sdmx_cols: Additional allowed column names, as a list or tuple.
            Defaults to ``['STRUCTURE', 'STRUCTURE_ID', 'ACTION']``.
        max_errors: Maximum number of unexpected columns to include in the
            error message. Defaults to ``1000``.

    Raises:
        ValueError: If any columns in the DataFrame are not in ``valid_columns``
            or ``sdmx_cols``, listing all offending names up to ``max_errors``.
    """
    sdmx_cols = list(_DEFAULT_SDMX_COLS) if sdmx_cols is None else list(sdmx_cols)
    unexpected = _get_unexpected_columns(df, valid_columns, sdmx_cols)
    if unexpected:
        capped = unexpected[:max_errors]
        msg = f"Found unexpected columns: {capped}"
        msg += _truncation_note(len(capped), len(unexpected), max_errors)
        raise ValueError(msg)


@typechecked
def validate_mandatory_columns(
    df: pd.DataFrame,
    mandatory_columns: list[str],
    sdmx_cols: list[str] | tuple[str, ...] | None = None,
) -> None:
    """Validate that all mandatory columns are present in the DataFrame.

    Args:
        df: The DataFrame to validate.
        mandatory_columns: List of mandatory component names.
        sdmx_cols: Additional mandatory column names, as a list or tuple.
            Defaults to ``['STRUCTURE', 'STRUCTURE_ID', 'ACTION']``.

    Raises:
        ValueError: If any mandatory column is absent from the DataFrame.
    """
    sdmx_cols = list(_DEFAULT_SDMX_COLS) if sdmx_cols is None else list(sdmx_cols)
    required_columns = set(mandatory_columns + sdmx_cols)
    missing_columns = sorted(required_columns - set(df.columns))

    if missing_columns:
        raise ValueError(f"Missing mandatory columns: {missing_columns}")


@typechecked
def validate_codelist_ids(
    df: pd.DataFrame,
    codelist_ids: dict[str, list[str]],
    max_errors: int = 1000,
) -> None:
    """Validate that all values in coded columns are within the allowed codelist IDs.

    Reports violations across all coded columns in a single error, capped at
    ``max_errors`` entries.

    Args:
        df: The DataFrame to validate.
        codelist_ids: Mapping of column name to list of allowed code IDs.
        max_errors: Maximum number of invalid-value entries to include in the
            error message across all columns. Defaults to ``1000``.

    Raises:
        ValueError: If any value in a coded column is not in the allowed IDs,
            listing all offending values (up to ``max_errors``) with their column.
    """
    violations = _get_codelist_violations(df, codelist_ids, max_errors)
    if violations:
        truncated = ""
        if len(violations) >= max_errors:
            truncated = f" … capped (max_errors={max_errors})"
        raise ValueError(
            f"Invalid codelist values found{truncated}:\n  "
            + "\n  ".join(f"'{col}': {val}" for col, val in violations)
        )


@typechecked
def validate_time_periods(
    df: pd.DataFrame,
    dtypes: dict[str, DataType],
    max_errors: int = 1000,
) -> None:
    """Validate that time-period columns hold values in their SDMX format.

    Each column whose data type is an SDMX time-period type (for example
    ``DataType.PERIOD``, i.e. ``ObservationalTimePeriod``, or
    ``DataType.REP_QUARTER``) must hold values of that type's form, such as
    ``2020``, ``2020-01``, ``2020-Q1`` or ``2020-01-01/P1Y``. Values are checked
    as printed, so a float year column, whose values print as ``2020.0``,
    fails. A date must exist in the calendar (``2021-02-29`` fails) and a
    time-zone offset must lie between ``-14:00`` and ``+14:00``. Nulls are
    skipped; :func:`validate_no_missing_values` reports them.

    Args:
        df: The DataFrame to validate.
        dtypes: Mapping of column name to its SDMX data type, such as
            ``extract_validation_info(schema)["uncoded_dtypes"]``. Columns
            with a type that is not a time period, or absent from ``df``, are
            ignored.
        max_errors: Maximum number of invalid values to include in the error
            message. Defaults to ``1000``.

    Raises:
        ValueError: If any value is not a valid time period of its column's
            type, listing the offending values (up to ``max_errors``) with
            their column and expected type.
    """
    violations = _get_time_period_violations(df, dtypes)
    if violations:
        shown = violations[:max_errors]
        truncated = _truncation_note(len(shown), len(violations), max_errors)
        raise ValueError(
            f"Invalid time periods found{truncated}:\n  "
            + "\n  ".join(_time_period_error(*violation) for violation in shown)
        )


@typechecked
def validate_duplicates(
    df: pd.DataFrame,
    dim_comp: list[str],
    max_errors: int = 1000,
) -> None:
    """Validate that there are no duplicate rows for a given set of key columns.

    Args:
        df: The DataFrame to validate.
        dim_comp: Column names forming the uniqueness key (dimensions).
        max_errors: Maximum number of duplicate key combinations to include in
            the error message. Defaults to ``1000``.

    Raises:
        ValueError: If duplicate rows are found, reporting the count and the
            offending key combinations (up to ``max_errors``).
    """
    duplicate_mask = df.duplicated(subset=dim_comp, keep=False)
    if duplicate_mask.any():
        dup_keys = df.loc[duplicate_mask, dim_comp].drop_duplicates().head(max_errors)
        total = df.loc[duplicate_mask, dim_comp].drop_duplicates().shape[0]
        truncated = _truncation_note(len(dup_keys), total, max_errors)
        raise ValueError(
            f"Found {duplicate_mask.sum()} duplicate rows across {total} key "
            f"combination(s) for {dim_comp}{truncated}:\n"
            f"{dup_keys.to_string(index=False)}"
        )


@typechecked
def validate_no_missing_values(
    df: pd.DataFrame,
    mandatory_columns: list[str],
    max_errors: int = 1000,
) -> None:
    """Validate that there are no missing values in mandatory columns.

    Args:
        df: The DataFrame to validate.
        mandatory_columns: List of mandatory column names to check.
        max_errors: Maximum number of rows with missing values to include in
            the error message. Defaults to ``1000``.

    Raises:
        ValueError: If missing values are found in any mandatory column,
            reporting the count and the offending rows (up to ``max_errors``).
    """
    missing_mask = df[mandatory_columns].isnull().any(axis=1)
    if missing_mask.any():
        sample = df.loc[missing_mask].head(max_errors)
        total = missing_mask.sum()
        truncated = _truncation_note(len(sample), int(total), max_errors)
        raise ValueError(
            f"Found {total} row(s) with missing values in "
            f"mandatory columns{truncated}:\n"
            + sample[mandatory_columns].to_string(index=True)
        )
