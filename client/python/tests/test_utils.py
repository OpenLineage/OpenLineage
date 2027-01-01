# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest
from openlineage.client.utils import deep_merge_dicts, import_from_string, try_import_from_string


def test_import_from_string():
    from openlineage.client.filter import ExactMatchFilter

    result = import_from_string("openlineage.client.filter.ExactMatchFilter")
    assert result == ExactMatchFilter


def test_import_from_string_unknown_path():
    with pytest.raises(ImportError):
        import_from_string("openlineage.client.non-existing-module")


def test_try_import_from_string():
    from openlineage.client.filter import ExactMatchFilter

    result = try_import_from_string("openlineage.client.filter.ExactMatchFilter")
    assert result == ExactMatchFilter


def test_try_import_from_string_unknown():
    result = try_import_from_string("openlineage.client.non-existing-module")
    assert result is None


def test_deep_merge_dicts_simple():
    dict1 = {"a": 1, "b": 2}
    dict2 = {"b": 3, "c": 4}
    expected = {"a": 1, "b": 3, "c": 4}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_nested():
    dict1 = {"a": {"x": 1}, "b": 2}
    dict2 = {"a": {"y": 2}, "b": 3, "c": 4}
    expected = {"a": {"x": 1, "y": 2}, "b": 3, "c": 4}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_overwrite():
    dict1 = {"a": {"x": 1}}
    dict2 = {"a": {"x": 2}}
    expected = {"a": {"x": 2}}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_non_dict_values():
    dict1 = {"a": 1, "b": {"x": 1}}
    dict2 = {"b": 2, "c": 3}
    expected = {"a": 1, "b": 2, "c": 3}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_scalar_replaced_by_dict():
    # dict2's value takes precedence when the two sides are not both dicts;
    # a scalar in dict1 must not be recursed into (it raised AttributeError).
    dict1 = {"transport": "http"}
    dict2 = {"transport": {"type": "console"}}
    expected = {"transport": {"type": "console"}}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_empty_dicts():
    dict1 = {}
    dict2 = {"a": 1}
    expected = {"a": 1}
    assert deep_merge_dicts(dict1, dict2) == expected


def test_deep_merge_dicts_case_and_underscore_insensitive():
    # Keys differing only in case/underscores are the same setting; the
    # higher-priority dict2 value must win regardless of spelling (issue #5368).
    dict1 = {"apiKey": "yaml-value", "messageKey": "yaml-msg"}
    dict2 = {"api_key": "code-value", "message_key": "code-msg"}
    expected = {"apiKey": "code-value", "messageKey": "code-msg"}
    assert deep_merge_dicts(dict1, dict2) == expected

    # Reverse spelling order collapses the same way.
    dict1 = {"api_key": "yaml-value"}
    dict2 = {"APIKEY": "code-value"}
    assert deep_merge_dicts(dict1, dict2) == {"api_key": "code-value"}

    # Unrelated keys are untouched; dict1's spelling is kept with dict2's value.
    dict1 = {"api_key": "yaml-value", "url": "http://x"}
    dict2 = {"apiKey": "code-value"}
    expected = {"api_key": "code-value", "url": "http://x"}
    assert deep_merge_dicts(dict1, dict2) == expected
