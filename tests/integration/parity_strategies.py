# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

r"""Hypothesis strategies for comparisons both engines are expected to agree on.

Each case is a source frame, a target derived from it by dropping, adding,
mutating, and nulling rows, and a configuration whose rules are drawn from a
menu that fits each column's type. Inputs where the two engines are documented
to differ are left out on purpose, so a failure is a real divergence:

- text is ASCII: DuckDB folds case differently on other scripts;
- regular expressions avoid `\d`, `\w`, and look-around, whose meaning varies
  by engine;
- a cast draws only text both engines read as one value, so no `inf`, no day
  written `2026-1-5`, and no seventh fraction digit, which pushdown counts as
  text that does not convert;
- no cast pushdown refuses, such as a date to its day number, or a float to
  text beside a column of another type;
- no Categorical, Enum, Duration, Null, nanosecond, or non-UTC timezone dtypes,
  which the DuckDB harness cannot round-trip faithfully;
- no rule field the backend's pushdown refuses, such as `datetime_format` on
  Postgres or `max_levenshtein_distance` on both backends, which
  `comparison_cases` drops when told to;
- no NaN or infinity when the backend's floats cannot hold them, as on SQL
  Server, when `comparison_cases` is told so;
- no subnormal float, such as `2e-313`: Postgres stops on arithmetic that
  underflows, as a relative tolerance on such a number does.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Final

import polars as pl
from hypothesis import strategies as st

from veridelta.models import DiffConfig, DiffRule

_TEXT_ALPHABET = "ABab01 \t_$.-"
"""ASCII letters in both cases, digits, a space and a tab, and the characters the regex menu
targets."""

_INT8_RANGE = (-128, 127)


@dataclass(frozen=True)
class _Kind:
    """One column type: its dtype, values, how a target drifts, and the rules that fit it.

    Attributes:
        dtype (pl.DataType): Polars dtype of the column on both sides.
        values (st.SearchStrategy[Any]): Non-null values.
        drift (Callable[[st.DrawFn, Any], Any]): A changed counterpart of a value.
        rules (st.SearchStrategy[dict[str, Any]]): `DiffRule` fields that suit the type.
        sibling (pl.DataType | None): Another dtype every value fits, which the
            target may store the column as when `strict_types` is on.
    """

    dtype: pl.DataType
    values: st.SearchStrategy[Any]
    drift: Callable[[st.DrawFn, Any], Any]
    rules: st.SearchStrategy[dict[str, Any]]
    sibling: pl.DataType | None = None


def _clamped(low: int, high: int) -> Callable[[st.DrawFn, Any], Any]:
    """Shift an integer by a small step, kept inside the type's range."""

    def drift(draw: st.DrawFn, value: Any) -> Any:
        step = draw(st.sampled_from([-10, -2, -1, 1, 2, 10]))
        return min(high, max(low, int(value) + step))

    return drift


def _float_drift(draw: st.DrawFn, value: Any) -> Any:
    """Shift a float across and along the tolerance boundaries, or make it non-finite."""
    choice = draw(st.sampled_from(["step", "nan", "inf"]))
    if choice == "nan":
        return float("nan")
    if choice == "inf":
        return float("inf")
    return float(value) + draw(st.sampled_from([-1.0, -0.5, 0.25, 0.5, 1.0, 2.0]))


def _finite_float_drift(draw: st.DrawFn, value: Any) -> Any:
    """Shift a float across and along the tolerance boundaries."""
    return float(value) + draw(st.sampled_from([-1.0, -0.5, 0.25, 0.5, 1.0, 2.0]))


def _decimal_drift(draw: st.DrawFn, value: Any) -> Any:
    """Shift a decimal by a cent or more."""
    return Decimal(value) + draw(
        st.sampled_from([Decimal("-1.00"), Decimal("0.01"), Decimal("0.50")])
    )


def _text_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change text the ways the text rules forgive, and ways they do not."""
    text = str(value)
    edits: list[str] = [
        text.upper(),
        text.lower(),
        f" {text}",
        f"{text} ",
        f"\t{text}",
        f"{text}\r\n",
        f"{text}-",
        f"{text}x",
        text[1:],
        text.replace("a", "b"),
    ]
    return draw(st.sampled_from(edits))


def _date_drift(draw: st.DrawFn, value: Any) -> Any:
    """Move a date by a day or a year."""
    return value + timedelta(days=draw(st.sampled_from([-1, 1, 365])))


def _datetime_drift(draw: st.DrawFn, value: Any) -> Any:
    """Move a timestamp by a microsecond, a second, or a day."""
    return value + draw(
        st.sampled_from([timedelta(microseconds=1), timedelta(seconds=-1), timedelta(days=1)])
    )


_NUMBER_CASTS: Final = ("Int64", "Float64", "String", "Boolean")
"""The `cast_to` targets a number or a boolean reaches alike in both engines."""


def _casts(*targets: str) -> st.SearchStrategy[dict[str, Any]]:
    """A rule that casts to one of the targets, sometimes with null equality."""
    return st.fixed_dictionaries(
        {"cast_to": st.sampled_from(targets)}, optional={"treat_null_as_equal": st.just(True)}
    )


def _numeric_rules(sentinel: object) -> st.SearchStrategy[dict[str, Any]]:
    """Rules for numbers: tolerances, a typed null sentinel, null equality, and a cast."""
    return st.one_of(
        st.just({}),
        st.fixed_dictionaries({"absolute_tolerance": st.sampled_from([0.5, 1.0, 2.0])}),
        st.fixed_dictionaries({"relative_tolerance": st.sampled_from([0.1, 0.5])}),
        st.just({"null_values": [sentinel]}),
        st.just({"treat_null_as_equal": True}),
        _casts(*_NUMBER_CASTS),
    )


def _integer_rules(sentinel: int) -> st.SearchStrategy[dict[str, Any]]:
    """Integer rules: the numeric menu plus zero padding."""
    return st.one_of(
        _numeric_rules(sentinel),
        st.fixed_dictionaries({"pad_zeros": st.sampled_from([0, 3, 6])}),
    )


@st.composite
def _text_rules(draw: st.DrawFn) -> dict[str, Any]:
    """Text rules, combined: regex, whitespace, case, a value map, and a similarity limit."""
    fields: dict[str, Any] = {}
    if draw(st.booleans()):
        fields["regex_replace"] = draw(
            st.sampled_from(
                [
                    {"-": ""},
                    {"[^A-Za-z0-9]": ""},
                    {"\\$": ""},
                    {"a+": "a"},
                    {"(A)(b)": "$2$1"},
                    {"([01])": "${1}$$"},
                ]
            )
        )
    if draw(st.booleans()):
        fields["whitespace_mode"] = draw(st.sampled_from(["left", "right", "both"]))
    if draw(st.booleans()):
        fields["case_insensitive"] = True
    if draw(st.booleans()):
        fields["value_map"] = draw(
            st.dictionaries(
                st.text(_TEXT_ALPHABET, max_size=3), st.text(_TEXT_ALPHABET, max_size=3), max_size=2
            )
        )
    if draw(st.booleans()):
        fields["max_levenshtein_distance"] = draw(st.integers(1, 2))
    if draw(st.booleans()):
        fields["null_values"] = draw(st.sampled_from([["N/A"], [""]]))
    if draw(st.booleans()):
        fields["treat_null_as_equal"] = True
    # Most drawn text is no number and no date, so both engines stop on it alike.
    if draw(st.integers(0, 3)) == 0:
        fields["cast_to"] = draw(
            st.sampled_from(["Int64", "Float64", "String", "Boolean", "Date", "Datetime"])
        )
    return fields


_TEMPORAL_RULES: st.SearchStrategy[dict[str, Any]] = st.one_of(
    st.just({}), st.just({"treat_null_as_equal": True})
)

_BOOLEAN_RULES: st.SearchStrategy[dict[str, Any]] = st.one_of(
    _TEMPORAL_RULES, _casts(*_NUMBER_CASTS)
)

_DATE_RULES: st.SearchStrategy[dict[str, Any]] = st.one_of(
    _TEMPORAL_RULES, _casts("String", "Date", "Datetime")
)

_GARBLED_NUMBER: Final = "1,5"
"""Text neither engine reads as a number."""


@st.composite
def _integer_text(draw: st.DrawFn) -> str:
    """Draw an integer written as text: plain, signed, zero-padded, or at the 64-bit ends."""
    number = draw(st.integers(-1000, 1000))
    return draw(
        st.sampled_from(
            [
                str(number),
                f"{number:+d}",
                f"{number:06d}",
                "9223372036854775807",
                "-9223372036854775808",
            ]
        )
    )


def _integer_text_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change written integer text: another number, another spelling, or text no cast reads."""
    return draw(
        st.sampled_from(
            [
                str(int(value) + 1),
                f"{int(value):+d}",
                f"{value}.5",
                f" {value}",
                "9223372036854775808",
                _GARBLED_NUMBER,
            ]
        )
    )


@st.composite
def _float_text(draw: st.DrawFn) -> str:
    """Draw a float written as text: plain, with an exponent, or with a bare decimal point."""
    number = draw(
        st.floats(-1e6, 1e6, allow_nan=False, allow_infinity=False, allow_subnormal=False)
    )
    whole = draw(st.integers(-1000, 1000))
    return draw(
        st.sampled_from(
            [
                repr(number),
                f"{number:.3e}",
                f"{number:.2E}",
                f"{number:+.4f}",
                f"{whole}.",
                f".{abs(whole)}",
                str(whole),
            ]
        )
    )


def _float_text_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change written float text: another number, another spelling, or text no cast reads."""
    number = float(value)
    return draw(
        st.sampled_from(
            [
                repr(number + 1.0),
                f"{number:.17e}",
                f"{value} ",
                _GARBLED_NUMBER,
            ]
        )
    )


def _date_text_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change a written date: the next day, another form, or a day its month lacks."""
    day = date.fromisoformat(value)
    return draw(
        st.sampled_from(
            [
                (day + timedelta(days=1)).isoformat(),
                f"{day:%d/%m/%Y}",
                f"{day:%Y-%m}-31",
                f"{day:%Y}-02-30",
            ]
        )
    )


@st.composite
def _moment_text(draw: st.DrawFn) -> str:
    """Draw a timestamp as the text a cast reads, with up to six fraction digits."""
    moment = draw(st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2030, 12, 31)))
    digits = draw(st.integers(0, 6))
    text = f"{moment:%Y-%m-%dT%H:%M:%S}.{moment.microsecond:06d}"
    return text[:19] if digits == 0 else text[: 20 + digits]


def _moment_text_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change a written timestamp: another moment, a space for the `T`, or an offset."""
    text = str(value)
    return draw(
        st.sampled_from(
            [draw(_moment_text()), text.replace("T", " "), f"{text}+00:00", f"{text[:17]}00"]
        )
    )


_STAMP_FORMAT = "%Y-%m-%d %H:%M:%S.%f"


_GARBLED_STAMP: Final = "not a time"
"""Text no timestamp format fits, which a rule may declare as a null sentinel."""


@st.composite
def _stamp_text(draw: st.DrawFn) -> str:
    """Draw a timestamp written as text with a one- to six-digit fraction."""
    moment = draw(st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2030, 12, 31)))
    digits = draw(st.integers(1, 6))
    return f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d}"[: 20 + digits]


def _stamp_drift(draw: st.DrawFn, value: Any) -> Any:
    """Change a written timestamp: lengthen its fraction, move it, or garble it.

    A garbled value stops both engines with the same error, unless the rule
    declares it as a null sentinel. A fraction stays within six digits. A
    local run also reads seven to nine, where a warehouse stops; that
    documented difference is pinned by `TestDatetimeFormatParity` instead.
    """
    text = str(value)
    longer = f"{text}0" if len(text) < 26 else text[:-1]
    return draw(st.sampled_from([longer, f"{text[:-1]}9", _GARBLED_STAMP, draw(_stamp_text())]))


KINDS: dict[str, _Kind] = {
    "int64": _Kind(
        pl.Int64(),
        st.integers(-1000, 1000),
        _clamped(-(2**31), 2**31 - 1),
        _integer_rules(-1),
        sibling=pl.Int32(),
    ),
    "int8": _Kind(pl.Int8(), st.integers(*_INT8_RANGE), _clamped(*_INT8_RANGE), _integer_rules(0)),
    "uint32": _Kind(
        pl.UInt32(),
        st.integers(0, 1000),
        _clamped(0, 2**32 - 1),
        _integer_rules(0),
        sibling=pl.UInt64(),
    ),
    "float64": _Kind(
        pl.Float64(),
        st.one_of(
            st.floats(-1e6, 1e6, allow_nan=False, allow_infinity=False, allow_subnormal=False),
            st.sampled_from([float("nan"), float("inf"), float("-inf"), -0.0]),
        ),
        _float_drift,
        _numeric_rules(-1.0),
    ),
    "decimal": _Kind(
        pl.Decimal(10, 2),
        st.decimals(min_value=-1000, max_value=1000, places=2),
        _decimal_drift,
        st.one_of(
            st.just({}),
            st.fixed_dictionaries({"absolute_tolerance": st.sampled_from([0.5, 1.0])}),
            st.just({"treat_null_as_equal": True}),
            _casts(*_NUMBER_CASTS),
        ),
        sibling=pl.Decimal(12, 4),
    ),
    "boolean": _Kind(
        pl.Boolean(),
        st.booleans(),
        lambda _draw, value: not value,
        _BOOLEAN_RULES,
    ),
    "text": _Kind(pl.String(), st.text(_TEXT_ALPHABET, max_size=6), _text_drift, _text_rules()),
    "date": _Kind(
        pl.Date(),
        st.dates(min_value=date(2000, 1, 1), max_value=date(2030, 12, 31)),
        _date_drift,
        _DATE_RULES,
    ),
    "integer_text": _Kind(
        pl.String(), _integer_text(), _integer_text_drift, _casts("Int64", "Float64")
    ),
    "float_text": _Kind(pl.String(), _float_text(), _float_text_drift, _casts("Float64")),
    "date_text": _Kind(
        pl.String(),
        st.dates(min_value=date(2000, 1, 1), max_value=date(2030, 12, 31)).map(date.isoformat),
        _date_text_drift,
        _casts("Date"),
    ),
    "moment_text": _Kind(pl.String(), _moment_text(), _moment_text_drift, _casts("Datetime")),
    "stamp_text": _Kind(
        pl.String(),
        _stamp_text(),
        _stamp_drift,
        st.fixed_dictionaries(
            {"datetime_format": st.just(_STAMP_FORMAT), "treat_null_as_equal": st.booleans()},
            optional={"null_values": st.just([_GARBLED_STAMP])},
        ),
    ),
    "datetime": _Kind(
        pl.Datetime("us"),
        st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2030, 12, 31)),
        _datetime_drift,
        _DATE_RULES,
    ),
}
"""Every column type the fuzzer generates, by name."""

_FINITE_FLOAT64 = _Kind(
    pl.Float64(),
    st.one_of(
        st.floats(-1e6, 1e6, allow_nan=False, allow_infinity=False, allow_subnormal=False),
        st.just(-0.0),
    ),
    _finite_float_drift,
    _numeric_rules(-1.0),
)
"""The float kind for a backend whose floats hold no NaN or infinity."""


@st.composite
def _cell(draw: st.DrawFn, kind: _Kind) -> Any:
    """Draw one value of a kind, NULL about one time in four."""
    if draw(st.integers(0, 3)) == 0:
        return None
    return draw(kind.values)


@st.composite
def _target_cell(draw: st.DrawFn, kind: _Kind, value: Any) -> Any:
    """Derive a target value: kept, drifted, nulled, or redrawn."""
    action = draw(st.sampled_from(["keep", "keep", "drift", "null", "redraw"]))
    if action == "keep":
        return value
    if action == "null":
        return None
    if action == "drift" and value is not None:
        return kind.drift(draw, value)
    return draw(_cell(kind))


@st.composite
def comparison_cases(
    draw: st.DrawFn, refused: frozenset[str] = frozenset(), *, finite_floats: bool = False
) -> tuple[DiffConfig, pl.DataFrame, pl.DataFrame]:
    """Draw a configuration and a source and target both engines should agree on.

    Args:
        draw (st.DrawFn): Hypothesis' draw function.
        refused (frozenset[str]): Rule fields to leave out of every rule,
            because the pushdown side would refuse them.
        finite_floats (bool): Whether to draw floats without NaN or infinity,
            because the pushdown side cannot store them.

    Returns:
        tuple[DiffConfig, pl.DataFrame, pl.DataFrame]: Keys on a unique `id`,
            one to three typed columns, and a rule for some of them.
    """
    kinds = {**KINDS, "float64": _FINITE_FLOAT64} if finite_floats else KINDS
    names = draw(st.lists(st.sampled_from(sorted(kinds)), min_size=1, max_size=3))
    columns = {f"c{index}_{name}": kinds[name] for index, name in enumerate(names)}
    strict = draw(st.booleans())
    rows = draw(st.integers(0, 8))

    source: dict[str, list[Any]] = {"id": list(range(rows))}
    for column, kind in columns.items():
        source[column] = [draw(_cell(kind)) for _ in range(rows)]

    kept = [index for index in range(rows) if draw(st.integers(0, 4)) != 0]
    added = draw(st.integers(0, 2))
    target: dict[str, list[Any]] = {"id": [*kept, *range(rows, rows + added)]}
    for column, kind in columns.items():
        drifted = [draw(_target_cell(kind, source[column][index])) for index in kept]
        target[column] = [*drifted, *(draw(_cell(kind)) for _ in range(added))]

    schema = {"id": pl.Int64(), **{column: kind.dtype for column, kind in columns.items()}}
    # Under strict_types a sibling type must fail the column; otherwise it
    # would compare by value, a case the hand-written parity suite covers.
    target_schema = {
        "id": pl.Int64(),
        **{
            column: kind.sibling
            if strict and kind.sibling is not None and draw(st.booleans())
            else kind.dtype
            for column, kind in columns.items()
        },
    }
    rules: list[DiffRule] = []
    for column, kind in columns.items():
        if not draw(st.booleans()):
            continue
        fields = {field: value for field, value in draw(kind.rules).items() if field not in refused}
        rules.append(DiffRule(column_names=[column], **fields))
    config = DiffConfig(
        primary_keys=["id"],
        rules=rules,
        strict_types=strict,
        default_absolute_tolerance=draw(st.sampled_from([0.0, 0.0, 0.5])),
        default_treat_null_as_equal=draw(st.booleans()),
    )
    return (
        config,
        pl.DataFrame(source, schema=schema),
        pl.DataFrame(target, schema=target_schema),
    )
