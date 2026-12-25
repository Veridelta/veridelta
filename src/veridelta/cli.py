# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""The `veridelta` command line.

Progress and diagnostics go to stderr, and only the requested result goes to
stdout. So `veridelta run --json | jq` needs no filtering, and the rules that
`veridelta crosswalk` and `veridelta suggest` print can be redirected straight into a file. Under
`--json`, a command that cannot finish prints its error there as one JSON
object, and exits with `EXIT_ERROR` rather than the code for drift. With
`--verbose`, Veridelta's own log records join the progress on stderr. A run
prints its warnings about a rule or a setting it skips there without the flag.
"""

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Final, get_args

from veridelta import __version__
from veridelta._provenance import collect_provenance, finished
from veridelta._terminal import printable, printable_text, printable_yaml
from veridelta.config import config_json_schema, files_config, load_config
from veridelta.engine import (
    DEFAULT_MAX_SHARE,
    DEFAULT_MIN_CONFIDENCE,
    DEFAULT_MIN_SUPPORT,
    DiffEngine,
)
from veridelta.exceptions import ConfigError, VerideltaError, is_panic
from veridelta.mcp_server import DEFAULT_ROW_CAP, Settings, allowed_host, serve
from veridelta.models import Baseline, SchemaMode
from veridelta.outputs import OUTPUTS, error_report, output_json_schema, validation_report
from veridelta.report import DEFAULT_MAX_ROWS, write_html, write_markdown
from veridelta.telemetry import send_otlp_metrics, write_otlp_metrics

if TYPE_CHECKING:
    from veridelta.models import DiffConfig, DiffRule, RuleSuggestion, SourceRef, ValueMapProposal

EXIT_MATCH = 0
"""Datasets agreed within `threshold`."""

EXIT_MISMATCH = 1
"""Datasets drifted, or `validate` found an error. CI treats it as failure."""

EXIT_ERROR = 3
"""The command could not finish, such as on a configuration error or an unreachable source."""

EXIT_USAGE = 2
"""The arguments do not fit together, as argparse exits for the ones it checks itself."""

DEFAULT_CONFIG = "veridelta.yaml"
"""The configuration file a command reads when `-c` names none."""

_LOG_FORMAT = "%(levelname)s %(name)s: %(message)s"
"""How a log record prints: its level, the logger that wrote it, and the message."""


def _progress(message: str, *, quiet: bool) -> None:
    """Write a progress line to stderr, which can name a file or quote the data."""
    if not quiet:
        print(printable_text(message), file=sys.stderr)


class _PrintableFormatter(logging.Formatter):
    """Format a log record as `printable_text` writes it, since a record can quote the data."""

    def format(self, record: logging.LogRecord) -> str:
        """Format the record, then escape what a terminal or a CI runner would act on."""
        return printable_text(super().format(record))


@contextmanager
def _logging(*, verbose: bool, warnings: bool) -> Generator[None, None, None]:
    """Print Veridelta's own log records to stderr while a command runs.

    With `verbose`, the `veridelta` logger prints at INFO. Otherwise, with
    `warnings`, the `veridelta.engine` logger prints its warnings: a rule or a
    setting the comparison skips, which names columns and settings and no
    value. Only Veridelta's loggers get the handler, so the drivers' loggers
    stay quiet. The handler is built here, so it writes to the `sys.stderr` of
    the moment. Removing it afterwards means a second command in the same
    process prints each record once.
    """
    if not (verbose or warnings):
        yield
        return
    logger = logging.getLogger("veridelta" if verbose else "veridelta.engine")
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_PrintableFormatter(_LOG_FORMAT))
    level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO if verbose else logging.WARNING)
    try:
        yield
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)


def _whole_number(text: str) -> int:
    """Parse a whole number."""
    try:
        return int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a whole number, got {text!r}") from None


def _row_limit(text: str) -> int:
    """Parse a row cap, such as `--html-max-rows`, which must be a whole number of zero or more."""
    value = _whole_number(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be zero or more, got {value}")
    return value


def _number(text: str) -> float:
    """Parse a numeric threshold."""
    try:
        return float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected a number, got {text!r}") from None


def _confidence(text: str) -> float:
    """Parse `--min-confidence`, a share above one half and at most one."""
    value = _number(text)
    if not 0.5 < value <= 1:
        raise argparse.ArgumentTypeError(f"must be above 0.5 and at most 1, got {text!r}")
    return value


def _share(text: str) -> float:
    """Parse a share above zero and at most one, such as `--sample-fraction`."""
    value = _number(text)
    if not 0 < value <= 1:
        raise argparse.ArgumentTypeError(f"must be above 0 and at most 1, got {text!r}")
    return value


def _at_least_one(text: str) -> int:
    """Parse a whole number of at least one, such as `--min-support` or `--max-rows`."""
    value = _whole_number(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {value}")
    return value


def _directory(text: str) -> Path:
    """Parse `--root` or `--output-dir`, a folder that exists, resolved."""
    path = Path(text).resolve()
    if not path.is_dir():
        raise argparse.ArgumentTypeError(f"not a directory: {text!r}")
    return path


def _host(text: str) -> str:
    """Parse `--allow-host`, a host in lowercase with no scheme or port."""
    try:
        return allowed_host(text)
    except ConfigError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


_TWO_FILES: Final = "FILE arguments and --key"
"""What holds the settings of a `run` on two files, as an error's advice names it."""


def _report_failure(
    exc: BaseException, *, as_json: bool, settings: str = "configuration file"
) -> int:
    """Explain on stderr why a command stopped, and as JSON on stdout under `--json`.

    Args:
        exc (BaseException): What stopped the command.
        as_json (bool): Whether stdout carries JSON, so the error goes there as
            one object too: `{"error": {"type": ..., "message": ...}}`.
        settings (str): What holds the command's settings, which the advice names.

    Returns:
        int: `EXIT_ERROR`.
    """
    if isinstance(exc, ConfigError):
        message = (
            f"\nConfiguration Error\n{exc}\n\nThis is a problem with the {settings}, "
            "not with the data. Correct the setting above and run again."
        )
        if settings == _TWO_FILES and "a rule with" in str(exc):
            # A schema error names the settings that pair or leave out a column,
            # and two FILE arguments hold none of them but the schema mode.
            message += (
                " A rule, and normalize_column_names, go in a configuration file, which "
                "veridelta run -c reads. With two FILE arguments, --schema-mode alone applies."
            )
    elif isinstance(exc, VerideltaError):
        message = f"\n{type(exc).__name__}\n{exc}"
    else:
        # Anything reaching here came from Polars or a driver, where the message
        # alone rarely says what the user should do about it. It can quote a
        # signed link, so it is printed as `--json` holds it, with no query.
        unread = error_report(exc)["error"]["message"]
        message = (
            f"\nUnexpected System Error\n{type(exc).__name__}: {unread}\n\nThis is a bug or "
            "an unsupported input. Please report it at "
            f"https://github.com/Veridelta/veridelta/issues with the {settings} "
            "and this message."
        )
    # An error can quote the data, such as a column name or a line of a file.
    print(printable_text(message), file=sys.stderr)
    if as_json:
        print(json.dumps(error_report(exc), indent=2))
    return EXIT_ERROR


def _file_arguments_problem(args: argparse.Namespace) -> str | None:
    """Say what is wrong with how `run`'s FILE arguments, `--key`, and `-c` combine, if anything."""
    files, keys = args.files, args.key
    if files and args.config is not None:
        return "compare two FILE arguments or the configuration file -c names, not both"
    if keys and not files:
        return "--key names the key of two FILE arguments; a configuration file sets primary_keys"
    if args.schema_mode and not files:
        return "--schema-mode applies to two FILE arguments; a configuration file sets schema_mode"
    if files and len(files) != 2:
        return f"name two files, the source and then the target, not {len(files)}"
    if files and not keys:
        return "name the primary key the two files share with --key, such as --key id"
    return None


def _run_configs(
    args: argparse.Namespace, *, quiet: bool
) -> "tuple[str | None, DiffConfig, SourceRef, SourceRef]":
    """Read `run`'s configuration file, or build one from two files and their keys.

    The file's path comes first, and None for two files, since no file names that run.
    """
    if args.files:
        source, target = args.files
        return (None, *files_config(source, target, args.key, schema_mode=args.schema_mode))
    path = str(args.config or DEFAULT_CONFIG)
    _progress(f"Loading configuration from {path}...", quiet=quiet)
    return (path, *load_config(path))


def run(args: argparse.Namespace) -> int:
    """Run the comparison a configuration file, or two files and their keys, describe.

    Args:
        args (argparse.Namespace): Parsed command-line arguments carrying the
            config path, or two files and `--key`, and the output options.

    Returns:
        int: `EXIT_MATCH` when the comparison falls within `threshold`,
            `EXIT_MISMATCH` for drift, `EXIT_USAGE` when the files, `--key`, and
            `-c` do not fit together, and `EXIT_ERROR` when it cannot finish.
    """
    problem = _file_arguments_problem(args)
    if problem is not None:
        print(f"veridelta run: error: {problem}", file=sys.stderr)
        return EXIT_USAGE
    return _compare(args)


def _compare(args: argparse.Namespace) -> int:
    """Run the comparison once `run`'s arguments fit together, and write what they ask for."""
    # `--json` changes what stdout carries; `--quiet` controls stderr. Keeping
    # them separate means `run --json` can still report where it wrote files.
    quiet = bool(args.quiet)

    started_at = datetime.now(UTC)
    try:
        config_path, diff_config, source_config, target_config = _run_configs(args, quiet=quiet)

        baseline = None if args.baseline is None else Baseline.read(args.baseline)
        baseline_path = None if args.baseline is None else str(args.baseline)
        provenance = collect_provenance(
            config_path,
            baseline_path,
            started_at=started_at,
            diff=diff_config,
            source=source_config,
            target=target_config,
        )
        _progress("Comparing...", quiet=quiet)
        result = DiffEngine.run_from_configs(
            diff_config, source_config, target_config, baseline=baseline, provenance=provenance
        )
        result = finished(result, datetime.now(UTC))
        summary = result.summary

        if not args.json:
            print(f"\n{summary.report_summary}")

        if diff_config.output_path and summary.artifacts_written:
            _progress(
                f"Artifacts saved to: {Path(diff_config.output_path).absolute()}", quiet=quiet
            )

        if args.html:
            written = write_html(result, args.html, max_rows=args.html_max_rows)
            _progress(f"HTML report saved to: {written.absolute()}", quiet=quiet)

        if args.markdown:
            summary_file = write_markdown(result, args.markdown, max_rows=args.markdown_max_rows)
            _progress(f"Markdown summary saved to: {summary_file.absolute()}", quiet=quiet)

        if args.save_baseline:
            saved = Baseline.of(result).write(args.save_baseline)
            _progress(f"Baseline saved to: {saved.absolute()}", quiet=quiet)

        # One timestamp, so the file and the export sent are the same bytes.
        observed = time.time_ns()
        if args.otel:
            metrics_file = write_otlp_metrics(
                result,
                args.otel,
                config_path=config_path,
                source=source_config,
                target=target_config,
                time_unix_nano=observed,
            )
            _progress(f"OpenTelemetry metrics saved to: {metrics_file.absolute()}", quiet=quiet)

        if args.otel_send:
            endpoint = send_otlp_metrics(
                result,
                config_path=config_path,
                source=source_config,
                target=target_config,
                time_unix_nano=observed,
            )
            _progress(f"OpenTelemetry metrics sent to: {endpoint}", quiet=quiet)

        if args.json:
            # Last, so a file that cannot be written leaves only its error on stdout.
            print(summary.model_dump_json(indent=2))
        return EXIT_MATCH if summary.is_match else EXIT_MISMATCH

    except Exception as exc:
        settings = _TWO_FILES if args.files else "configuration file"
        return _report_failure(exc, as_json=bool(args.json), settings=settings)


def _merge_advice(rule: "DiffRule", column: str) -> str:
    """Say where a proposed map for `column` belongs, given the rule governing it."""
    if len(rule.column_names) > 1 or (rule.pattern is not None and rule.column_names):
        return (
            f"That rule also governs other columns, so move {printable(column, quote=True)} "
            "into a rule of its own with the same settings and add these entries there."
        )
    if rule.pattern is not None:
        return (
            f"That rule matches by pattern, so add a rule listing "
            f"{printable(column, quote=True)} by name, with the same settings and these "
            "entries: a rule naming a column wins over a pattern."
        )
    return "Add these entries to its value_map instead of pasting a second rule."


def _report_proposals(
    proposals: Sequence["ValueMapProposal"], rules: Sequence["DiffRule"], *, quiet: bool
) -> None:
    """Explain on stderr what was proposed and why."""
    if not proposals:
        _progress("No value_map entries met the thresholds.", quiet=quiet)
    for proposal in proposals:
        count = len(proposal.entries)
        _progress(
            f"{printable(proposal.column)}: {count} new value_map "
            f"{'entry' if count == 1 else 'entries'}",
            quiet=quiet,
        )
        for entry in proposal.entries:
            _progress(
                f"  {printable(entry.source_value, quote=True)} -> "
                f"{printable(entry.target_value, quote=True)}: "
                f"{entry.agreeing_rows:,} of {entry.rows:,} rows ({entry.confidence:.1%})",
                quiet=quiet,
            )
        index = proposal.governing_rule_index
        if index is not None:
            # This note ignores `quiet`: only one rule governs a column, so pasting the
            # printed rule as it stands changes nothing.
            print(
                f"Note: rules[{index}] already governs "
                f"{printable(proposal.column, quote=True)}. "
                + _merge_advice(rules[index], proposal.column),
                file=sys.stderr,
            )


def crosswalk(args: argparse.Namespace) -> int:
    """Propose `value_map` rules from how the configured datasets line up.

    Args:
        args (argparse.Namespace): Parsed command-line arguments carrying the
            config path, the thresholds, and the output options.

    Returns:
        int: `EXIT_MATCH` once proposals are computed, whether or not any were
            found, and `EXIT_ERROR` when they cannot be.
    """
    quiet = bool(args.quiet)
    try:
        _progress(f"Loading configuration from {args.config}...", quiet=quiet)
        diff_config, source_config, target_config = load_config(args.config)

        _progress("Lining up source and target values...", quiet=quiet)
        proposals = DiffEngine.propose_value_maps_from_configs(
            diff_config,
            source_config,
            target_config,
            min_confidence=args.min_confidence,
            min_support=args.min_support,
            sample_fraction=args.sample_fraction,
        )
    except Exception as exc:
        return _report_failure(exc, as_json=bool(args.json))

    if args.json:
        print(json.dumps([proposal.model_dump(mode="json") for proposal in proposals], indent=2))
        return EXIT_MATCH

    _report_proposals(proposals, diff_config.rules, quiet=quiet)
    if proposals:
        rules = [
            proposal.to_rule().model_dump(mode="json", exclude_none=True, exclude_defaults=True)
            for proposal in proposals
        ]
        # YAML quotes any value it would read as another type, such as `Y` or `1`.
        print(printable_yaml({"rules": rules}), end="")
    return EXIT_MATCH


def _key_text(keys: dict[str, object]) -> str:
    """Name one row by its primary keys, such as `id=3`."""
    return ", ".join(
        f"{printable(name)}={printable(value, quote=True)}" for name, value in keys.items()
    )


def _setting_text(value: object) -> str:
    """Write one suggested setting's value as the YAML rule writes it, such as `0.005`."""
    if isinstance(value, float):
        return f"{value:g}"
    return value if isinstance(value, str) else json.dumps(value)


def _report_suggestions(suggestions: Sequence["RuleSuggestion"], *, quiet: bool) -> None:
    """Explain on stderr what each suggested rule explains, and where it goes."""
    if not suggestions:
        _progress("No rule explains the differences within --max-share.", quiet=quiet)
    for suggestion in suggestions:
        settings = ", ".join(
            f"{name} {_setting_text(value)}" for name, value in suggestion.settings.items()
        )
        gap = (
            ""
            if suggestion.largest_gap is None
            else f", the largest gap {suggestion.largest_gap:.6g}"
        )
        _progress(
            f"{printable(suggestion.column)}: {settings} explains "
            f"{suggestion.explained:,} of {suggestion.differing:,} differing rows{gap}",
            quiet=quiet,
        )
        examples = "; ".join(_key_text(keys) for keys in suggestion.examples)
        _progress(f"  for example {examples}", quiet=quiet)
        index = suggestion.governing_rule_index
        if index is not None:
            # This note ignores `quiet`, as crosswalk's does: a rule pasted after the one
            # that governs the column changes nothing.
            print(
                f"Note: rules[{index}] governs {printable(suggestion.column, quote=True)} "
                "today. The rule below keeps its settings for this column: put it first in rules.",
                file=sys.stderr,
            )


def suggest(args: argparse.Namespace) -> int:
    """Suggest rules that would explain the differences between the configured datasets.

    Args:
        args (argparse.Namespace): Parsed command-line arguments carrying the
            config path, `max_share`, and the output options.

    Returns:
        int: `EXIT_MATCH` once suggestions are computed, whether or not any were
            found, and `EXIT_ERROR` when they cannot be.
    """
    quiet = bool(args.quiet)
    try:
        _progress(f"Loading configuration from {args.config}...", quiet=quiet)
        diff_config, source_config, target_config = load_config(args.config)

        _progress("Comparing, and trying each rule...", quiet=quiet)
        suggestions = DiffEngine.suggest_rules_from_configs(
            diff_config, source_config, target_config, max_share=args.max_share
        )
    except Exception as exc:
        return _report_failure(exc, as_json=bool(args.json))

    if args.json:
        print(json.dumps([item.model_dump(mode="json") for item in suggestions], indent=2))
        return EXIT_MATCH

    _report_suggestions(suggestions, quiet=quiet)
    if suggestions:
        rules = [
            item.rule.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
            for item in suggestions
        ]
        print(printable_yaml({"rules": rules}), end="")
    return EXIT_MATCH


def schema(args: argparse.Namespace) -> int:
    """Print a JSON Schema on stdout: the configuration file's, or one output's.

    Args:
        args (argparse.Namespace): Parsed arguments carrying `output`: `run`,
            `validate`, `crosswalk`, `suggest`, `baseline`, or `error` for what that file holds
            with `--json`, or None for configuration files.

    Returns:
        int: `EXIT_MATCH`.
    """
    printed = config_json_schema() if args.output is None else output_json_schema(args.output)
    print(json.dumps(printed, indent=2))
    return EXIT_MATCH


def mcp(args: argparse.Namespace) -> int:
    """Serve the MCP tools over stdio until the agent's host disconnects.

    The tools read configuration files only under the `--root` folders, or
    the current directory when none is given. The server runs in the first,
    so a relative path in a tool call or in a configuration file resolves
    there, as it would for a person running the command line in it. Stdout
    carries the protocol, so this command prints nothing else there. Values
    from the data stay out of every result unless `--allow-row-values` is
    given, and then a call returns at most `--max-rows` of them. A run
    writes the rows that differ under `--output-dir`, and under a root only
    with `--allow-row-values`. A side connects to another machine only when
    `--allow-host` names its host.

    Args:
        args (argparse.Namespace): Parsed arguments carrying the roots, the
            row-value settings, the output folder, and the allowed hosts.

    Returns:
        int: `EXIT_MATCH` once the host disconnects or Ctrl-C stops the server,
            and `EXIT_ERROR` when it cannot start, such as without the `mcp`
            extra, or when a reader's credential variable has a shape the
            server cannot mask.
    """
    try:
        settings = Settings(
            tuple(args.root or [Path.cwd()]),
            allow_row_values=args.allow_row_values,
            max_rows=args.max_rows,
            allow_queries=args.allow_queries,
            allowed_hosts=tuple(args.allow_host or ()),
            output_dir=args.output_dir,
        )
        os.chdir(settings.roots[0])
        serve(settings)
    except KeyboardInterrupt:
        # Ctrl-C is how a person stops a server they started by hand.
        return EXIT_MATCH
    except Exception as exc:
        # The server reads no configuration file as it starts: a refusal there is of
        # an option or of a reader's credential variable, and a bug report needs only
        # the options, never the environment, which holds the credentials.
        held = "options or environment" if isinstance(exc, ConfigError) else "options"
        return _report_failure(exc, as_json=False, settings=f"server's {held}")
    return EXIT_MATCH


def _plural(count: int, noun: str) -> str:
    """Write a count with its noun, such as `1 error` or `2 warnings`."""
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def validate(args: argparse.Namespace) -> int:
    """Check a configuration for what would stop a run, without reading any rows.

    Offline by default. With `--schemas`, it also connects and checks the rules
    against each side's stored columns. Findings go to stdout, one `error:` or
    `warning:` line each, or as one JSON object with `--json`. The verdict goes
    to stderr.

    Args:
        args (argparse.Namespace): Parsed arguments carrying the config path,
            `schemas`, `allow_missing_env`, `json`, and `quiet`.

    Returns:
        int: `EXIT_MATCH` when there are no errors, warnings or not,
            `EXIT_MISMATCH` when there is one, and `EXIT_ERROR` when the
            check cannot finish.
    """
    try:
        findings = DiffEngine.check_config_file(
            args.config,
            schemas=bool(args.schemas),
            allow_missing_env=bool(args.allow_missing_env),
        )
    except Exception as exc:
        return _report_failure(exc, as_json=bool(args.json))

    report = validation_report(args.config, findings)
    errors, warnings = report["errors"], report["warnings"]
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        for finding in findings:
            print(printable_text(f"{finding.severity}: {finding.message}"))

    if errors:
        verdict = f"{_plural(len(errors), 'error')}, {_plural(len(warnings), 'warning')}."
    elif warnings:
        verdict = f"valid, with {_plural(len(warnings), 'warning')}."
    else:
        verdict = "valid."
    _progress(f"{args.config}: {verdict}", quiet=bool(args.quiet))
    return EXIT_MISMATCH if errors else EXIT_MATCH


def _config_parent(default: str | None) -> argparse.ArgumentParser:
    """Return a parent parser with `-c`, whose absence reads `veridelta.yaml`."""
    parent = argparse.ArgumentParser(add_help=False)
    parent.add_argument(
        "-c",
        "--config",
        default=default,
        help=f"Path to the YAML configuration file (default: {DEFAULT_CONFIG}).",
    )
    return parent


def _verbose_parent() -> argparse.ArgumentParser:
    """Return a parent parser with `-v`, for every command that reads data."""
    parent = argparse.ArgumentParser(add_help=False)
    parent.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Log connections, reads, and statements to stderr, with timings. "
        "No line holds a credential or SQL.",
    )
    return parent


def _add_output_flags(parser: argparse.ArgumentParser, *, json_help: str, quiet_help: str) -> None:
    """Add `--json` and `-q`, which each command but `schema` and `mcp` takes, with its own help."""
    parser.add_argument("--json", action="store_true", help=json_help)
    parser.add_argument("-q", "--quiet", action="store_true", help=quiet_help)


def _add_run_arguments(run_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `run`."""
    run_parser.add_argument(
        "files",
        nargs="*",
        metavar="FILE",
        help="Two files to compare on --key, the source and then the target, in place of "
        "a configuration file. Each file's suffix sets its format.",
    )
    run_parser.add_argument(
        "-k",
        "--key",
        action="append",
        metavar="COLUMN",
        help="A primary key column of the two FILE arguments. Repeat it for a key of "
        "several columns.",
    )
    run_parser.add_argument(
        "--schema-mode",
        choices=get_args(SchemaMode),
        metavar="MODE",
        help="Which columns the two FILE arguments must share: exact (the default), "
        "allow_additions, allow_removals, or intersection, which compares the columns "
        "both files have and reports the rest.",
    )
    _add_output_flags(
        run_parser,
        json_help="Print the summary as JSON on stdout instead of a formatted report, or the "
        "error when the run cannot finish.",
        quiet_help="Suppress progress messages on stderr.",
    )
    run_parser.add_argument(
        "--baseline",
        metavar="PATH",
        help="Accept the drift the JSON file PATH lists, and fail only on drift it does not.",
    )
    run_parser.add_argument(
        "--save-baseline",
        metavar="PATH",
        help="Also write the drift this run finds to PATH, as the file --baseline reads.",
    )
    run_parser.add_argument(
        "--html",
        metavar="PATH",
        help="Also write a standalone HTML report to PATH.",
    )
    run_parser.add_argument(
        "--html-max-rows",
        type=_row_limit,
        default=DEFAULT_MAX_ROWS,
        metavar="N",
        help=f"Rows to embed per HTML table before truncating (default: {DEFAULT_MAX_ROWS}).",
    )
    run_parser.add_argument(
        "--markdown",
        metavar="PATH",
        help="Also write a short Markdown summary to PATH, for CI job summaries and PR comments.",
    )
    run_parser.add_argument(
        "--markdown-max-rows",
        type=_row_limit,
        default=0,
        metavar="N",
        help=(
            "Changed values to list in the Markdown summary, lowest keys first "
            "(default: 0, which lists none)."
        ),
    )
    run_parser.add_argument(
        "--otel",
        metavar="PATH",
        help="Also write the run's metrics to the file PATH as OTLP/JSON. --otel-send sends them.",
    )
    run_parser.add_argument(
        "--otel-send",
        action="store_true",
        help=(
            "Also send the run's metrics as OTLP/JSON to the OTLP/HTTP endpoint the "
            "OTEL_EXPORTER_OTLP_* variables set (default: http://localhost:4318/v1/metrics)."
        ),
    )


def _add_crosswalk_arguments(crosswalk_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `crosswalk`."""
    crosswalk_parser.add_argument(
        "--min-confidence",
        type=_confidence,
        default=DEFAULT_MIN_CONFIDENCE,
        metavar="SHARE",
        help=(
            "Share of a source value's rows that must agree on one target value, above 0.5 "
            f"(default: {DEFAULT_MIN_CONFIDENCE})."
        ),
    )
    crosswalk_parser.add_argument(
        "--min-support",
        type=_at_least_one,
        default=DEFAULT_MIN_SUPPORT,
        metavar="N",
        help=f"Agreeing rows an entry needs (default: {DEFAULT_MIN_SUPPORT}).",
    )
    crosswalk_parser.add_argument(
        "--sample-fraction",
        type=_share,
        default=1.0,
        metavar="SHARE",
        help="Share of source rows to read, chosen by primary key (default: 1.0).",
    )
    _add_output_flags(
        crosswalk_parser,
        json_help="Print the proposals and their evidence as JSON on stdout instead of YAML, "
        "or the error when they cannot be computed.",
        quiet_help="Suppress progress and evidence on stderr.",
    )


def _add_suggest_arguments(suggest_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `suggest`."""
    suggest_parser.add_argument(
        "--max-share",
        type=_share,
        default=DEFAULT_MAX_SHARE,
        metavar="SHARE",
        help=(
            "Largest gap a tolerance may explain, as a share of the larger of its two values, "
            f"above 0 and at most 1 (default: {DEFAULT_MAX_SHARE})."
        ),
    )
    _add_output_flags(
        suggest_parser,
        json_help="Print the suggestions and their evidence as JSON on stdout instead of YAML, "
        "or the error when they cannot be computed.",
        quiet_help="Suppress progress and evidence on stderr.",
    )


def _add_validate_arguments(validate_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `validate`."""
    validate_parser.add_argument(
        "--schemas",
        action="store_true",
        help=(
            "Also connect, read each side's columns, and check the rules against them. A "
            "table is probed without its rows. A CSV, JSON, JSON Lines, Excel, or Avro file "
            "is read whole, since its values decide its columns."
        ),
    )
    validate_parser.add_argument(
        "--allow-missing-env",
        action="store_true",
        help=(
            "Read an unset ${NAME} as the text NAME and warn, instead of failing, so a "
            "file can be checked without its secrets."
        ),
    )
    _add_output_flags(
        validate_parser,
        json_help="Print the findings as one JSON object on stdout, or the error when the "
        "check cannot finish.",
        quiet_help="Suppress the verdict line on stderr.",
    )


def _add_schema_arguments(schema_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `schema`."""
    schema_parser.add_argument(
        "output",
        nargs="?",
        choices=OUTPUTS,
        help="The output whose schema to print, instead of the configuration file's.",
    )


def _add_mcp_arguments(mcp_parser: argparse.ArgumentParser) -> None:
    """Add the arguments of `mcp`."""
    mcp_parser.add_argument(
        "--root",
        action="append",
        type=_directory,
        metavar="DIR",
        help=(
            "A folder the tools may read configuration files and data on this machine "
            "from. Repeat it for more folders. The server runs in the first (default: the "
            "current directory)."
        ),
    )
    mcp_parser.add_argument(
        "--allow-row-values",
        action="store_true",
        help=(
            "Let read_discrepancies, propose_value_maps, and suggest_rules return values "
            "from the data. Also let a run write the rows that differ to an output_path "
            "under a root, and let a file side set any reader option, read a file of any "
            "name as CSV, and take any first line as its column names. Off by default."
        ),
    )
    mcp_parser.add_argument(
        "--output-dir",
        type=_directory,
        metavar="DIR",
        help=(
            "A folder a run may write the rows that differ under, when a configuration's "
            "output_path points into it, with or without --allow-row-values. Name one that "
            "the agent's own tools do not read. Without it, a run writes those rows only "
            "under a root, and only with --allow-row-values."
        ),
    )
    mcp_parser.add_argument(
        "--allow-queries",
        action="store_true",
        help=(
            "Let a tool run a side's query, which can name a column after a value, so it "
            "needs --allow-row-values. A DuckDB file's query runs as SELECT statements "
            "alone, and still reads other files only from under the roots, and on Windows "
            "none at all. A SQLite or MotherDuck query never runs. Off by default."
        ),
    )
    mcp_parser.add_argument(
        "--allow-host",
        action="append",
        type=_host,
        metavar="HOST",
        help=(
            "A host a side may connect to, such as a database server, a bucket, or a URL's "
            "host, in lowercase. Repeat it for more hosts. Without it, a tool reads only data on this "
            "machine, MotherDuck, Hugging Face, or BigQuery with the server's own credentials."
        ),
    )
    mcp_parser.add_argument(
        "--max-rows",
        type=_at_least_one,
        default=DEFAULT_ROW_CAP,
        metavar="N",
        help=f"The most rows, or value map entries, one call returns (default: {DEFAULT_ROW_CAP}).",
    )


def build_parser() -> argparse.ArgumentParser:
    """Construct the argument parser.

    Returns:
        argparse.ArgumentParser: Parser covering every subcommand and flag.
    """
    parser = argparse.ArgumentParser(
        prog="veridelta",
        description=(
            "Compare two datasets on their primary keys under rules you declare, "
            "on a laptop, in CI, or inside a warehouse."
        ),
    )
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"veridelta {__version__}",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)
    # `crosswalk`, `suggest`, and `validate` read the configuration file named here.
    config = _config_parent(DEFAULT_CONFIG)
    # Every command but `schema` reads data, so it can log what it reads.
    verbose = _verbose_parent()
    # `run`'s -c defaults to None, so two FILE arguments can tell it was not given.
    _add_run_arguments(
        subparsers.add_parser(
            "run", parents=[_config_parent(None), verbose], help="Run a Veridelta comparison."
        )
    )
    _add_crosswalk_arguments(
        subparsers.add_parser(
            "crosswalk",
            parents=[config, verbose],
            help="Propose value_map rules from how source and target values line up.",
        )
    )
    _add_suggest_arguments(
        subparsers.add_parser(
            "suggest",
            parents=[config, verbose],
            help="Suggest rules that would explain the differences, each with its evidence.",
        )
    )
    _add_validate_arguments(
        subparsers.add_parser(
            "validate",
            parents=[config, verbose],
            help="Check a configuration for what would stop a run, without reading any rows.",
        )
    )
    _add_schema_arguments(
        subparsers.add_parser(
            "schema",
            help="Print the JSON Schema for configuration files, or for what a command prints "
            "with --json.",
        )
    )
    _add_mcp_arguments(
        subparsers.add_parser(
            "mcp",
            parents=[verbose],
            help="Serve checks and comparisons to an AI agent as Model Context Protocol tools, "
            "over stdio.",
        )
    )
    return parser


def main() -> None:
    """Run the command named on the command line and exit with its status code."""
    args = build_parser().parse_args()

    # Built at call time, so a patched handler is the one dispatched.
    commands: dict[str, Callable[[argparse.Namespace], int]] = {
        "run": run,
        "crosswalk": crosswalk,
        "suggest": suggest,
        "validate": validate,
        "schema": schema,
        "mcp": mcp,
    }
    # `schema` reads no configuration and logs nothing, so it has no `--verbose`. Only a
    # run warns unasked: `suggest` tries rules of its own, each of which draws a warning,
    # and the server's stderr belongs to the program that started it.
    with _logging(verbose=getattr(args, "verbose", False), warnings=args.command == "run"):
        try:
            code = commands[args.command](args)
        except BaseException as exc:
            # A panic in Polars or in a driver is no `Exception`, so no command catches
            # it, and an uncaught one would exit 1, the code for drift.
            if not is_panic(exc):
                raise
            code = _report_failure(exc, as_json=bool(getattr(args, "json", False)))
    sys.exit(code)


if __name__ == "__main__":
    main()
