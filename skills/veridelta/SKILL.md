---
name: veridelta
description: Compares two datasets with the Veridelta command line and reports what differs, keeping row values out of the reply. Use when a task compares two tables or files, checks a data migration or pipeline change, or writes or fixes a veridelta.yaml file.
metadata:
  version: "1.20.0"
---

# Compare two datasets with Veridelta

Veridelta compares two datasets, such as two files or two warehouse tables, under the rules in a YAML configuration file. These steps keep a run predictable and a reply free of row values.

## Steps

1. Check the configuration file. `validate` reads no rows, and by default connects to nothing:

    ```bash
    veridelta validate -c veridelta.yaml --json
    ```

    Fix each entry in `errors` before a run. Its place in the file is in `findings`, as a `path` of keys, or as a `line` and `column` counted from 1. The command exits `1` when there is an error, and `3`, with an `error` object, when the check cannot finish.

2. Run the comparison, so stdout carries only the summary:

    ```bash
    veridelta run -c veridelta.yaml --json
    ```

    Two files that need no rules need no configuration file: `veridelta run legacy.csv modern.csv --key id --json`.

    A column on one side only stops the run with a `ConfigError` that names it. Ask the user which way to go on before choosing one: a rule with `rename_to` or `ignore: true`, `normalize_column_names: true`, or a looser `schema_mode`. Each one changes what the verdict covers.

3. Read the exit code before the output. `0` is a match within `threshold`, and `1` is drift: both print the summary on stdout. `3` is a run that could not finish: stdout holds one object, `{"error": {"type": ..., "message": ...}}`, and stderr explains it too. A `ConfigError` means the configuration needs a fix. `2` is an invalid command line.

    Some stops ask for a choice about the data, and the message names the choices. Ask the user before making one, and never remove a rule to get a verdict:

    - A `DataIntegrityError` that counts the values a `datetime_format` does not fit. The format is wrong, or the column holds a placeholder such as `N/A`, which the rule's `null_values` declares. When the error says that every value of the other side fits, the two sides write their dates in two forms: keep the format for the side it fits, and read the other side as dates where it is read, such as with `schema_overrides` on a CSV file of ISO dates.
    - A `ConfigError` that refuses a reader option, such as `ignore_errors`, or one the reader does not take. Remove it, or use the name the message gives.
    - A `ConfigError` for a key written twice in the file. Merge the two blocks, and ask which one was meant where they disagree.
    - In a pushdown run, a `ConfigError` for a `regex_replace` pattern that holds `\d`, `\w`, `\s`, `\b`, or a class by name. Write the characters out, as the message shows.

    A run also writes lines that start with `WARNING veridelta.engine:` to stderr when a rule, or a setting of a rule, does nothing. Pass them on, since such a rule forgives nothing.

4. Report the counts, and the columns in `column_mismatches`, which is all the summary holds. Report the columns the run did not compare too, from `ignored_columns`, `source_only_columns`, and `target_only_columns`. Call a match complete only when `is_complete_match` is true. Leave row values out of a reply unless the user asks for them. The discrepancy files, the HTML report, a Markdown summary that lists values, the proposals of `veridelta crosswalk`, and the example keys of `veridelta suggest` all hold row values.

5. When two columns hold the same values in different encodings, such as `Y` and `true`, propose a `value_map` from the data:

    ```bash
    veridelta crosswalk -c veridelta.yaml --json
    ```

    Show the proposals and their evidence to the user before adding them to the configuration.

6. When a column differs by small amounts, such as rounding, padding, case, a date format, or a spelling of NULL, suggest a rule from the data:

    ```bash
    veridelta suggest -c veridelta.yaml --json
    ```

    Each suggestion names the rows it explains, and its example keys come from the data. Show the suggestions to the user before adding a rule: a rule forgives what it explains in later runs too, such as every gap below a tolerance.

## As MCP tools

Where the `mcp` extra is installed, `veridelta mcp` serves steps 1, 2, 5, and 6 as Model Context Protocol tools: `validate_config`, `run_comparison`, `propose_value_maps`, and `suggest_rules`. They return what `veridelta validate --json`, `veridelta run --json`, `veridelta crosswalk --json`, and `veridelta suggest --json` print. Another tool, `describe_schema`, lists one side's columns and their types, and reads no rows, which helps when a rule must name a column. `read_discrepancies` returns the rows that differ. It, `propose_value_maps`, and `suggest_rules` return values from the data, so they work only on a server started with `--allow-row-values`. Keep those values out of a reply unless the user asks. A side on another machine, such as a database or a bucket, opens only on a server started with `--allow-host` for its host. The guide for AI agents shows how to register the server with a host.

A server started without `--allow-row-values` holds back more than rows, and each refusal says what to change:

- A CSV, Excel, or JSON file whose first row holds data needs `has_header: false` in the side's `options`. A tool names a file's columns only when no name could be a value, so it also refuses a real header such as `2024`.
- `run_comparison` refuses a configuration that sets `output_path`, unless the path lies under the folder the server was started with as `--output-dir`. Remove the setting, or ask the user for that folder.
- A side's `query` runs only on a server started with `--allow-queries`, and on a DuckDB file only as `SELECT` statements. A SQLite or MotherDuck `query` never runs, so read a `table` instead.

When a tool refuses, tell the user what it refused and why. Ask before reading the same data another way, since the person who started the server chose what an agent sees.

## Writing a configuration

`veridelta schema` prints the JSON Schema of the configuration file. Check a draft against it, then run `veridelta validate`.

## Checking the output

`veridelta schema run` prints the JSON Schema of what `veridelta run --json` prints. `veridelta schema validate`, `crosswalk`, `suggest`, `baseline`, and `error` print the others. Check what you parse against them.

On a pull request, the comment the GitHub Action keeps ends with the run's summary as JSON, on the line after `<!-- veridelta-summary`, in an HTML comment that readers never see. Parse that line to read the result without running the comparison again.

## Fixing drift in a loop

After changing a pipeline, run the comparison again, on the pull request or with `veridelta run --json`, and read `added_count`, `removed_count`, `changed_count`, and `column_mismatches`. Find the cause in the change, not in the data, fix it, and run again. Stop when the run matches, or when the drift left is what the user asked for, and report the counts and the columns. Never add a rule or raise `threshold` to make a run pass unless the user agrees. When the user accepts the drift left, record it with `veridelta run --save-baseline accepted.json`, and pass `--baseline accepted.json` to later runs, which then fail only on new drift.

## Reference

- The guide for AI agents: https://veridelta.github.io/veridelta/agents/
- Every page of the docs in one file: https://veridelta.github.io/veridelta/llms-full.txt
