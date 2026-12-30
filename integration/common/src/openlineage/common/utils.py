# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
import logging
import os
import re
from collections.abc import Generator
from typing import Any, TextIO

logger = logging.getLogger(__name__)


def get_from_nullable_chain(source: Any, chain: list[str]) -> Any | None:
    """
    Get object from nested structure of objects, where it's not guaranteed that
    all keys in the nested structure exist.
    Intended to replace chain of `dict.get()` statements.
    Example usage:
    if not job._properties.get('statistics')\
        or not job._properties.get('statistics').get('query')\
        or not job._properties.get('statistics').get('query')\
            .get('referencedTables'):
        return None
    result = job._properties.get('statistics').get('query')\
            .get('referencedTables')
    becomes:
    result = get_from_nullable_chain(properties, ['statistics', 'query', 'queryPlan'])
    if not result:
        return None
    """
    try:
        for next_key in chain:
            if isinstance(source, dict):
                source = source.get(next_key)
            else:
                source = getattr(source, next_key)
        return source
    except AttributeError:
        return None


def get_from_multiple_chains(source: dict[str, Any], chains: list[list[str]]) -> Any | None:
    for chain in chains:
        result = get_from_nullable_chain(source, chain)
        if result:
            return result
    return None


# Known dbt options that take a value, so the token after one is its value and
# not another option. Boolean flags are not listed: they take no value. This
# is the common set, not every dbt option.
DBT_VALUE_OPTIONS = frozenset(
    [
        "--log-format",
        "--log-format-file",
        "--log-level",
        "--log-level-file",
        "--log-path",
        "--target-path",
        "--profiles-dir",
        "--project-dir",
        "--profile",
        "-t",
        "--target",
        "--vars",
        "--state",
        "--exclude",
    ]
)


def parse_single_arg(args, keys: list[str], default=None) -> str | None:
    """
    In provided argument list, find the last occurrence of any of the keys and return its value.
    Values can be passed as one argument {key}={value}, as two: {key} {value}, or attached
    to a short key: -tprod. The last occurrence wins, matching how dbt (click) resolves a
    repeated single-value option, so an override appended after a default takes effect.
    A value belonging to another known dbt option is not read as an option itself, so
    `--log-path -tmp` does not overwrite the target with `mp`. dbt's short on/off
    flags can be grouped before `-t`, so `-qtprod` and `-qt prod` read `prod`.
    """
    result = default
    i = 0
    while i < len(args):
        arg = args[i]
        if arg in DBT_VALUE_OPTIONS and arg not in keys:
            i += 2
            continue
        if "-t" in keys:
            # Grouped short flags, e.g. -qtprod for -q -t prod. Only dbt's
            # short on/off flags (q, d, x, f) can precede the t. The rest
            # after the t is the value as written, so -qt=prod reads
            # "=prod" like dbt (click), unlike the direct form -t=prod.
            grouped = re.match(r"^-[qdxf]+t([\s\S]*)$", arg)
            if grouped:
                if grouped.group(1):
                    result = grouped.group(1)
                elif i + 1 < len(args):
                    result = args[i + 1]
                    i += 1
                i += 1
                continue
        for key in keys:
            if arg == key:
                if i + 1 < len(args):
                    result = args[i + 1]
                    i += 1
                break
            if arg.startswith(f"{key}="):
                result = arg.split("=", 1)[1]
                break
            if len(key) == 2 and key[0] == "-" and key[1] != "-" and arg.startswith(key):
                # Attached short-option value, e.g. -tprod for -t prod.
                result = arg[len(key) :]
                break
        i += 1
    return result


def parse_multiple_args(args, keys: list[str], default=None) -> list[str]:
    """
    Given a list of arguments that support syntax such as `--key=value1 value2`
    (like `--model`), return a list of values associated with the given keys.
    """
    parsed_values = []

    for key in keys:
        cur_key = None
        cur_value = None

        for arg in args:
            # `--foo bar baz` case
            if arg == key:
                cur_key = arg
                # A repeated key starts a fresh value, so drop the previous one
                # instead of letting the append below collect it a second time.
                cur_value = None
            # `--foo=bar baz` case: first value is attached, following bare
            # values belong to the same key until the next flag.
            elif arg.startswith(f"{key}="):
                cur_key = key
                cur_value = None
                parsed_values.append(arg.split("=", 1)[1])
            elif cur_key:
                # Done the with current key
                if arg.startswith("-") and cur_key:
                    cur_key = None
                    cur_value = None
                # If we reach here, then arg is the next value for the current key
                else:
                    cur_value = arg

            # Add cur_value only if it's set, if cur_key is set and the argument is
            if cur_key and cur_value:
                parsed_values.append(cur_value)
                cur_value = None

    return parsed_values or default or []


def add_command_line_arg(command_line: list[str], arg_name: str, arg_value: str):
    command_line = list(command_line)
    arg_name_index = None
    try:
        arg_name_index = command_line.index(arg_name)
    except ValueError:
        # arg_name is not in list
        pass

    if arg_name_index is not None:
        if arg_name_index + 1 >= len(command_line):
            command_line.append(arg_value)
        else:
            command_line[arg_name_index + 1] = arg_value
    else:
        command_line.append(arg_name)
        if arg_value:
            command_line.append(arg_value)

    return command_line


def add_command_line_args(command_line: list[str], arg_names: list[str], arg_values: list[str]):
    for i in range(len(arg_names)):
        arg_name = arg_names[i]
        arg_value = arg_values[i]
        command_line = add_command_line_arg(command_line, arg_name, arg_value)
    return command_line


def add_or_replace_command_line_option(
    command_line: list[str], option: str, replace_option: str | None = None
) -> list[str]:
    """
    If replace_option is ignored then the option is simply added
    """
    command_line = list(command_line)
    if replace_option:
        try:
            replace_option_index = command_line.index(replace_option)
            command_line[replace_option_index] = option
        except ValueError:
            command_line.append(option)
    else:
        command_line.append(option)

    return command_line


def has_command_line_option(command_line: list[str], command_option: str) -> bool:
    # parse_single_arg accepts both `{key} {value}` and `{key}={value}`, so an
    # option present in the inline form must be reported here too.
    return any(arg == command_option or arg.startswith(f"{command_option}=") for arg in command_line)


def remove_command_line_option(
    command_line: list[str], command_option: str, remove_value: bool = False
) -> list[str]:
    if not has_command_line_option(command_line, command_option):
        return command_line

    command_line = list(command_line)
    # Remove every occurrence: a repeated option left behind would reach dbt,
    # which does not know the OpenLineage-only options removed this way.
    while has_command_line_option(command_line, command_option):
        command_option_index = next(
            i
            for i, arg in enumerate(command_line)
            if arg == command_option or arg.startswith(f"{command_option}=")
        )

        # The inline `{key}={value}` form carries its value in the same token, so
        # popping the option already removes the value.
        inline_value = command_line[command_option_index].startswith(f"{command_option}=")

        # Remove the option itself
        command_line.pop(command_option_index)

        # Optionally remove the value if requested and it exists (space-separated form only)
        if (
            remove_value
            and not inline_value
            and command_option_index < len(command_line)
            and not command_line[command_option_index].startswith("-")
        ):
            # Remove the value as well
            command_line.pop(command_option_index)

    return command_line


def has_lines(text_file: TextIO):
    current_cursor = text_file.tell()
    lines = text_file.readlines()
    text_file.seek(current_cursor)
    return len(lines) > 0


class IncrementalFileReader:
    def __init__(self, text_file: TextIO):
        """
        dbt process writes to the log file incrementally. Sometimes lines are written incomplete.
        This class is responsible of reading complete lines only and returns them via its methods.
        """
        self.text_file = text_file
        self.incomplete_chunks: list[str] = []
        self.chunk_size = 65536

    def read_lines(self, max_read_size: int) -> Generator[str, Any, None]:
        logger.debug("Reading %d bytes from %s", max_read_size, self.text_file.name)
        read_since_start = 0
        current_read = 0

        while max_read_size > 0:
            to_read = min(max_read_size, self.chunk_size)
            read_data = self.text_file.read(to_read)

            if not read_data:
                break

            max_read_size -= len(read_data)
            read_since_start += len(read_data)
            current_read += len(read_data)

            if current_read >= 100000:
                logger.debug("Read %d bytes. Left to read %d bytes", read_since_start, max_read_size)
                current_read = 0

            separators = []
            pos = 0
            while True:
                sep_pos = read_data.find(os.linesep, pos)
                if sep_pos == -1:
                    break
                separators.append(sep_pos)
                pos = sep_pos + 1

            if separators:
                incomplete_line = "".join(self.incomplete_chunks)
                full_data = incomplete_line + read_data
                lines = []
                start = 0

                for sep_pos in separators:
                    actual_pos = len(incomplete_line) + sep_pos
                    lines.append(full_data[start:actual_pos])
                    start = actual_pos + 1

                yield from lines

                # no sep at the end
                self.incomplete_chunks = [full_data[start:]]
            else:
                # no separators at all - accumulate chunks instead of concatenating strings
                # it's more efficient to do only one large concat at the end when we
                # find out where the separator is
                self.incomplete_chunks.append(read_data)

        logger.debug("Finished reading, read %d bytes", read_since_start)
