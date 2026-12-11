"""Shared fixtures for the retail lakehouse used by the benchmark suite."""

from __future__ import annotations

import pytest

from lakeguard.benchmark import find_scenarios, load_suite
from lakeguard.engine import LocalEngine
from lakeguard.lineage import LineageGraph


@pytest.fixture(scope="session")
def suite():
    return load_suite(find_scenarios())


@pytest.fixture
def engine(suite):
    local = LocalEngine()
    local.execute(suite.shared_setup)
    yield local
    local.close()


@pytest.fixture
def lineage(suite):
    graph = LineageGraph()
    graph.ingest_sql(suite.shared_setup)
    return graph
