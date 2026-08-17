"""Table-driven tests for :class:`ConsumerConfig` + :class:`TenantConsumerConfig`
+ :func:`consumer_name` (TPRD §7.3, §15.32).

Covers CONV-5 ``__post_init__`` validation; specifically:

* ``ConsumerConfig.stream`` / ``name`` regex enforcement.
* ``ConsumerConfig`` numeric knob lower bounds (``ack_wait>=0``,
  ``max_deliver>=-1``, ``max_ack_pending>=0``).
* :class:`TenantConsumerConfig` adds ``_TENANT_ID_REGEX`` enforcement that
  matches Tenant KV / Object stores per TPRD §15.32 — single source of
  truth.
* :func:`consumer_name` returns ``f'{module}-{tenant_id}'``.

[traces-to: TPRD-§7.3-ConsumerConfig]
[traces-to: TPRD-§15.32]
"""

from __future__ import annotations

import pytest

from motadata_py_sdk.events.jetstream._consumer_config import (
    ConsumerConfig,
    DeliverPolicy,
    TenantConsumerConfig,
    consumer_name,
)
from motadata_py_sdk.events.utils import (
    MaxTenantIDLength,
    ValidationError,
)


# --- ConsumerConfig happy path ---------------------------------------------


def test_consumerconfig_minimum_required_fields() -> None:
    cfg = ConsumerConfig(stream="S1", name="orders-worker")
    assert cfg.stream == "S1"
    assert cfg.name == "orders-worker"
    assert cfg.filter_subjects == []
    assert cfg.ack_wait == 30.0
    assert cfg.max_deliver == 5
    assert cfg.max_ack_pending == 1000
    assert cfg.deliver_policy is DeliverPolicy.ALL
    assert cfg.metadata == {}


def test_consumerconfig_full_fields() -> None:
    cfg = ConsumerConfig(
        stream="orders-v2",
        name="orders-fanout",
        filter_subjects=["orders.created", "orders.updated"],
        ack_wait=60.0,
        max_deliver=10,
        max_ack_pending=5000,
        deliver_policy=DeliverPolicy.NEW,
        description="orders fanout v2",
        metadata={"version": "2"},
    )
    assert cfg.deliver_policy is DeliverPolicy.NEW
    assert cfg.metadata == {"version": "2"}


def test_consumerconfig_zero_sentinels_accepted() -> None:
    """0 / 0 / 0 are sentinels — impl substitutes defaults at registration."""
    cfg = ConsumerConfig(
        stream="S1", name="c1", ack_wait=0, max_deliver=0, max_ack_pending=0,
    )
    assert cfg.ack_wait == 0
    assert cfg.max_deliver == 0


def test_consumerconfig_max_deliver_minus_one_unlimited() -> None:
    """-1 means unlimited; explicitly accepted."""
    cfg = ConsumerConfig(stream="S1", name="c1", max_deliver=-1)
    assert cfg.max_deliver == -1


# --- ConsumerConfig validation table ---------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "marker"),
    [
        ({"stream": "", "name": "c"}, "validation error: stream: "),
        ({"stream": "bad stream", "name": "c"}, "validation error: stream: "),
        ({"stream": "S", "name": ""}, "validation error: name: "),
        ({"stream": "S", "name": "bad name"}, "validation error: name: "),
        (
            {"stream": "S", "name": "c", "filter_subjects": ["bad sub!"]},
            r"validation error: filter_subjects\[0\]",
        ),
        (
            {"stream": "S", "name": "c", "ack_wait": -0.001},
            "validation error: ack_wait: ",
        ),
        (
            {"stream": "S", "name": "c", "max_deliver": -2},
            "validation error: max_deliver: ",
        ),
        (
            {"stream": "S", "name": "c", "max_ack_pending": -1},
            "validation error: max_ack_pending: ",
        ),
        (
            {"stream": "S", "name": "c", "description": "x" * 1025},
            "validation error: description: ",
        ),
    ],
    ids=[
        "empty_stream",
        "stream_with_space",
        "empty_name",
        "name_with_space",
        "filter_subject_invalid",
        "negative_ack_wait",
        "max_deliver_lt_neg1",
        "negative_max_ack_pending",
        "description_too_long",
    ],
)
def test_consumerconfig_validation_rejections(
    kwargs: dict[str, object], marker: str,
) -> None:
    with pytest.raises(ValidationError, match=marker):
        ConsumerConfig(**kwargs)  # type: ignore[arg-type]


# --- TenantConsumerConfig happy path + tenant_id regex (§15.32) -----------


def test_tenantconsumerconfig_minimum_required_fields() -> None:
    cfg = TenantConsumerConfig(
        stream="S1", module="orders-worker", tenant_id="acme",
    )
    assert cfg.tenant_id == "acme"


def test_tenantconsumerconfig_tenant_id_with_hyphen_underscore_digits() -> None:
    """_TENANT_ID_REGEX permits ``[A-Za-z0-9][A-Za-z0-9_-]*``."""
    TenantConsumerConfig(stream="S1", module="m", tenant_id="acme")
    TenantConsumerConfig(stream="S1", module="m", tenant_id="acme-2024")
    TenantConsumerConfig(stream="S1", module="m", tenant_id="ACME_v1")
    TenantConsumerConfig(stream="S1", module="m", tenant_id="0abc")


@pytest.mark.parametrize(
    ("tenant_id", "marker"),
    [
        ("", "validation error: tenant_id: "),
        ("-acme", "validation error: tenant_id: "),  # leading hyphen
        ("acme!", "validation error: tenant_id: "),  # special char
        ("acme tenant", "validation error: tenant_id: "),  # space
        ("acme.subspace", "validation error: tenant_id: "),  # dot
    ],
    ids=["empty", "leading_hyphen", "bang", "space", "dot"],
)
def test_tenantconsumerconfig_tenant_id_regex_enforced(
    tenant_id: str, marker: str,
) -> None:
    """§15.32 single-source-of-truth: tenant_id must match
    ``_TENANT_ID_REGEX`` — same regex enforced by Tenant KV/Object stores."""
    with pytest.raises(ValidationError, match=marker):
        TenantConsumerConfig(stream="S1", module="m", tenant_id=tenant_id)


def test_tenantconsumerconfig_tenant_id_max_length_enforced() -> None:
    """tenant_id length capped at MaxTenantIDLength."""
    too_long = "a" * (MaxTenantIDLength + 1)
    with pytest.raises(ValidationError, match="validation error: tenant_id: "):
        TenantConsumerConfig(stream="S1", module="m", tenant_id=too_long)


@pytest.mark.parametrize(
    ("kwargs", "marker"),
    [
        (
            {"stream": "", "module": "m", "tenant_id": "t"},
            "validation error: stream: ",
        ),
        (
            {"stream": "S", "module": "", "tenant_id": "t"},
            "validation error: module: ",
        ),
        (
            {"stream": "S", "module": "m", "tenant_id": "t", "ack_wait": -1.0},
            "validation error: ack_wait: ",
        ),
        (
            {
                "stream": "S",
                "module": "m",
                "tenant_id": "t",
                "filter_subjects": ["bad sub!"],
            },
            r"validation error: filter_subjects\[0\]",
        ),
        (
            {
                "stream": "S",
                "module": "m",
                "tenant_id": "t",
                "max_deliver": -10,
            },
            "validation error: max_deliver: ",
        ),
        (
            {
                "stream": "S",
                "module": "m",
                "tenant_id": "t",
                "max_ack_pending": -1,
            },
            "validation error: max_ack_pending: ",
        ),
        (
            {
                "stream": "S",
                "module": "m",
                "tenant_id": "t",
                "description": "x" * 1025,
            },
            "validation error: description: ",
        ),
    ],
    ids=[
        "empty_stream",
        "empty_module",
        "negative_ack_wait",
        "filter_subject_invalid",
        "max_deliver_too_low",
        "negative_max_ack_pending",
        "description_too_long",
    ],
)
def test_tenantconsumerconfig_inherited_validations(
    kwargs: dict[str, object], marker: str,
) -> None:
    with pytest.raises(ValidationError, match=marker):
        TenantConsumerConfig(**kwargs)  # type: ignore[arg-type]


# --- consumer_name --------------------------------------------------------


def test_consumer_name_format() -> None:
    """consumer_name is the durable-name derivation rule (TPRD §7.3)."""
    assert consumer_name("orders", "acme") == "orders-acme"
    assert consumer_name("billing", "tenant-42") == "billing-tenant-42"


def test_consumer_name_used_by_tenant_consumer_factory_invariant() -> None:
    """The format MUST match the Tenant KV/Object stores' overlay key shape;
    pinned by the explicit ``module-tenant_id`` separator."""
    tid = "tid-1"
    name = consumer_name("mod", tid)
    assert name.startswith("mod-")
    assert name.endswith(tid)
