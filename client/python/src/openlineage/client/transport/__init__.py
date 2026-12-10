# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from openlineage.client.transport.amazon_datazone import AmazonDataZoneConfig, AmazonDataZoneTransport
from openlineage.client.transport.async_http import AsyncHttpConfig, AsyncHttpTransport
from openlineage.client.transport.composite import CompositeTransport
from openlineage.client.transport.console import ConsoleTransport
from openlineage.client.transport.datadog import DatadogConfig, DatadogTransport
from openlineage.client.transport.factory import DefaultTransportFactory
from openlineage.client.transport.file import FileTransport
from openlineage.client.transport.gcplineage import GCPLineageConfig, GCPLineageTransport
from openlineage.client.transport.http import HttpConfig, HttpTransport
from openlineage.client.transport.kafka import KafkaConfig, KafkaTransport
from openlineage.client.transport.msk_iam import MSKIAMConfig, MSKIAMTransport
from openlineage.client.transport.noop import NoopTransport
from openlineage.client.transport.transform.transform import (
    TransformConfig,
    TransformTransport,
)
from openlineage.client.transport.transport import Config, Transport, TransportFactory

_factory = DefaultTransportFactory()


def _register_builtin_transport(transport_class: type[Transport]) -> None:
    # `Transport.kind` is optional on the base class, but every built-in transport sets it
    if transport_class.kind is None:
        msg = f"{transport_class.__name__} does not set `kind`"
        raise ValueError(msg)
    _factory.register_transport(transport_class.kind, transport_class)


for _transport_class in (
    CompositeTransport,
    HttpTransport,
    AsyncHttpTransport,
    KafkaTransport,
    MSKIAMTransport,
    ConsoleTransport,
    NoopTransport,
    FileTransport,
    TransformTransport,
    AmazonDataZoneTransport,
    DatadogTransport,
    GCPLineageTransport,
):
    _register_builtin_transport(_transport_class)
del _transport_class


def get_default_factory() -> DefaultTransportFactory:
    return _factory


# decorator to wrap transports with
def register_transport(clazz: type[Transport]) -> type[Transport]:
    assert clazz.kind is not None
    _factory.register_transport(clazz.kind, clazz)
    return clazz


__all__ = [
    "AmazonDataZoneConfig",
    "AmazonDataZoneTransport",
    "AsyncHttpConfig",
    "AsyncHttpTransport",
    "CompositeTransport",
    "Config",
    "ConsoleTransport",
    "DatadogConfig",
    "DatadogTransport",
    "FileTransport",
    "GCPLineageConfig",
    "GCPLineageTransport",
    "HttpConfig",
    "HttpTransport",
    "KafkaConfig",
    "KafkaTransport",
    "MSKIAMConfig",
    "MSKIAMTransport",
    "NoopTransport",
    "TransformConfig",
    "TransformTransport",
    "Transport",
    "TransportFactory",
    "get_default_factory",
    "register_transport",
]
