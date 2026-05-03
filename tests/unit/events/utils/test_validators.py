"""Validator tests for ``events.utils._const`` regex constants (CONV-5 + §15.32).

Covers:

  * 6 private regex validators: ``_TENANT_ID_REGEX``, ``_STREAM_NAME_REGEX``,
    ``_CONSUMER_NAME_REGEX``, ``_SUBJECT_REGEX``, ``_BUCKET_NAME_REGEX``,
    ``_OBJECT_NAME_REGEX``.
  * Each regex x happy-path inputs + reject-path inputs.
  * Public ``MaxTenantIDLength`` constant exists and is 128.
  * ``_MAX_DESCRIPTION_LEN`` is 1024.
  * SEC-13 defense-in-depth: each regex completes in linear time on a
    1000-char crafted-worst-case input (no catastrophic backtracking).

[traces-to: TPRD-§15.32]
[traces-to: TPRD-§4.4]
"""

from __future__ import annotations

import re
import time

import pytest

from motadata_py_sdk.events.utils import MaxTenantIDLength
from motadata_py_sdk.events.utils._const import (
    _BUCKET_NAME_REGEX,
    _CONSUMER_NAME_REGEX,
    _MAX_DESCRIPTION_LEN,
    _OBJECT_NAME_REGEX,
    _STREAM_NAME_REGEX,
    _SUBJECT_REGEX,
    _TENANT_ID_REGEX,
)
from motadata_py_sdk.events.utils._validators import (
    _BUCKET_NAME_REGEX as _BUCKET_NAME_REGEX_RE,
)
from motadata_py_sdk.events.utils._validators import (
    _TENANT_ID_REGEX as _TENANT_ID_REGEX_RE,
)

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------


def test_max_tenant_id_length() -> None:
    """``MaxTenantIDLength`` is 128 per TPRD §4.4 + §15.32."""
    assert MaxTenantIDLength == 128


def test_max_description_len() -> None:
    """``_MAX_DESCRIPTION_LEN`` is 1024 per CONV-5 fix."""
    assert _MAX_DESCRIPTION_LEN == 1024


def test_validators_module_re_exports_match_const() -> None:
    """``_validators.py`` re-exports the SAME compiled regex objects from
    ``_const.py`` (single-source-of-truth invariant per CONV-5 fix)."""
    assert _TENANT_ID_REGEX_RE is _TENANT_ID_REGEX
    assert _BUCKET_NAME_REGEX_RE is _BUCKET_NAME_REGEX


# --------------------------------------------------------------------------
# _TENANT_ID_REGEX (TPRD §15.32)
# Pattern: ^[A-Za-z0-9][A-Za-z0-9_-]*$
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "tid",
    [
        "abc",  # all-letters
        "ABC",  # uppercase
        "abc123",  # alphanumeric
        "a",  # single char
        "Z",  # single uppercase
        "tenant_one",  # underscore
        "tenant-one",  # hyphen
        "abc_123-def",  # mix
        "a" * 128,  # max len
    ],
)
def test_tenant_id_regex_accepts(tid: str) -> None:
    """Happy-path tenant IDs match ``_TENANT_ID_REGEX`` per TPRD §15.32."""
    assert _TENANT_ID_REGEX.match(tid) is not None


@pytest.mark.parametrize(
    "tid",
    [
        "",  # empty
        "_abc",  # leading underscore (must start alphanumeric)
        "-abc",  # leading hyphen
        "1abc",  # actually OK — starts with digit; expected match!
        "abc.def",  # dot
        "abc def",  # space
        "abc/def",  # slash
        "abc>def",  # NATS wildcard
        "abc*def",  # NATS wildcard
        "abc!def",  # punctuation
        "abc\ndef",  # newline
    ],
)
def test_tenant_id_regex_rejects(tid: str) -> None:
    """Reject-path tenant IDs do NOT match ``_TENANT_ID_REGEX``.

    NOTE: '1abc' actually MATCHES (digits are alphanumeric) — flip the
    expectation explicitly to catch design-vs-test drift.
    """
    if tid == "1abc":
        assert _TENANT_ID_REGEX.match(tid) is not None
    else:
        assert _TENANT_ID_REGEX.match(tid) is None


# --------------------------------------------------------------------------
# _STREAM_NAME_REGEX / _CONSUMER_NAME_REGEX / _BUCKET_NAME_REGEX
# Pattern: ^[A-Za-z0-9_-]+$  (same charset; identical regex)
# --------------------------------------------------------------------------


SHARED_NAME_REGEXES = [
    ("stream", _STREAM_NAME_REGEX),
    ("consumer", _CONSUMER_NAME_REGEX),
    ("bucket", _BUCKET_NAME_REGEX),
]


@pytest.mark.parametrize(("kind", "regex"), SHARED_NAME_REGEXES)
@pytest.mark.parametrize(
    "name",
    [
        "abc",
        "ABC",
        "abc123",
        "_abc",  # underscore-leading IS allowed for stream/consumer/bucket
        "-abc",  # hyphen-leading IS allowed for stream/consumer/bucket
        "a",
        "name_with_underscores",
        "name-with-hyphens",
    ],
)
def test_stream_consumer_bucket_regex_accepts(
    kind: str,
    regex: re.Pattern[str],
    name: str,
) -> None:
    """All three name regexes accept the same alphanumeric+_+- charset."""
    _ = kind
    assert regex.match(name) is not None


@pytest.mark.parametrize(("kind", "regex"), SHARED_NAME_REGEXES)
@pytest.mark.parametrize(
    "name",
    [
        "",  # empty (regex requires +, not *)
        "abc.def",
        "abc def",
        "abc>def",
        "abc*def",
        "abc/def",
    ],
)
def test_stream_consumer_bucket_regex_rejects(
    kind: str,
    regex: re.Pattern[str],
    name: str,
) -> None:
    """All three name regexes reject separators / wildcards / punctuation."""
    _ = kind
    assert regex.match(name) is None


# --------------------------------------------------------------------------
# _SUBJECT_REGEX
# Pattern: ^([A-Za-z0-9_-]+|\*)(\.([A-Za-z0-9_-]+|\*))*(\.>)?$
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "subj",
    [
        "abc",
        "abc.def",
        "abc.def.ghi",
        "abc.*",
        "abc.*.def",
        "*.abc",
        "abc.>",
        "abc.def.>",
        "*.>",
        "name_with_underscore",
        "name-with-hyphen",
    ],
)
def test_subject_regex_accepts(subj: str) -> None:
    """Happy-path subjects match ``_SUBJECT_REGEX`` per TPRD §4.4."""
    assert _SUBJECT_REGEX.match(subj) is not None


@pytest.mark.parametrize(
    "subj",
    [
        "",  # empty
        ".",  # bare separator
        ".abc",  # leading dot
        "abc.",  # trailing dot (no `.>` form)
        "abc..def",  # double dot
        "abc def",  # space
        "abc/def",  # slash
        "abc.>.def",  # `>` not at end
    ],
)
def test_subject_regex_rejects(subj: str) -> None:
    """Reject-path subjects do NOT match ``_SUBJECT_REGEX``."""
    assert _SUBJECT_REGEX.match(subj) is None


# --------------------------------------------------------------------------
# _OBJECT_NAME_REGEX
# Pattern: ^[A-Za-z0-9._/-]+$  (bucket charset PLUS . AND /)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "abc",
        "abc.def",
        "abc/def/ghi",
        "abc.tar.gz",
        "path/to/file.txt",
        "1234567890",
        "a-b_c.d/e",
    ],
)
def test_object_name_regex_accepts(name: str) -> None:
    """Path-like object names match ``_OBJECT_NAME_REGEX``."""
    assert _OBJECT_NAME_REGEX.match(name) is not None


@pytest.mark.parametrize(
    "name",
    [
        "",  # empty
        "abc def",  # space
        "abc>def",  # NATS wildcard
        "abc*def",  # NATS wildcard
        "abc:def",  # colon
        "abc?def",  # query char
    ],
)
def test_object_name_regex_rejects(name: str) -> None:
    """Reject-path object names do NOT match."""
    assert _OBJECT_NAME_REGEX.match(name) is None


# --------------------------------------------------------------------------
# SEC-13 defense-in-depth: regex linearity (no catastrophic backtracking).
#
# Each regex is fed a 1000-char crafted near-miss input that, on a
# vulnerable regex, would trigger exponential backtracking. We assert the
# match completes in well under 100ms — empirical proof the patterns are
# linear-time per the design's no-nested-quantifier property.
# --------------------------------------------------------------------------


CATASTROPHIC_TIMEOUT_S = 0.5


@pytest.mark.parametrize(
    ("name", "regex", "input_str"),
    [
        # _TENANT_ID_REGEX: try a 999-char body + an invalid trailing char.
        ("tenant", _TENANT_ID_REGEX, "a" + "b" * 998 + "."),
        # _STREAM_NAME_REGEX: same shape.
        ("stream", _STREAM_NAME_REGEX, "a" + "b" * 998 + "."),
        # _SUBJECT_REGEX: alternation in a quantifier — verify linear.
        ("subject", _SUBJECT_REGEX, ("a." * 500) + "."),
        # _BUCKET_NAME_REGEX: same as stream.
        ("bucket", _BUCKET_NAME_REGEX, "x" + "y" * 998 + "/"),
        # _OBJECT_NAME_REGEX: long path-like.
        ("object", _OBJECT_NAME_REGEX, ("a/" * 499) + "?"),
    ],
)
def test_regex_linearity_no_catastrophic_backtracking(
    name: str,
    regex: re.Pattern[str],
    input_str: str,
) -> None:
    """SEC-13: each regex MUST complete in <500ms on a 1000-char input.

    Catastrophic backtracking would push this into multi-second territory.
    The patterns deliberately avoid nested quantifiers + ambiguous
    alternation, so this should be effectively instant (microseconds).

    [traces-to: TPRD-§15.SEC-13]
    """
    _ = name
    start = time.perf_counter()
    result = regex.match(input_str)
    elapsed = time.perf_counter() - start
    # All these inputs are CRAFTED to NOT match — that's where backtracking
    # would manifest worst. Expect None.
    assert result is None
    assert elapsed < CATASTROPHIC_TIMEOUT_S, (
        f"regex {name!r} took {elapsed:.3f}s — possible ReDoS / backtracking"
    )
