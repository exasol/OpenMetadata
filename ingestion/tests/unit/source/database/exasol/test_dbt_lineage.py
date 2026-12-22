#  Copyright 2026 Collate
#  Licensed under the Collate Community License, Version 1.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#  https://github.com/open-metadata/OpenMetadata/blob/main/ingestion/LICENSE
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""
Unit tests for dbt lineage on an Exasol service. Exasol has no catalog level: it is
ingested under the database `default`, and dbt-exasol's compiled SQL names tables as
`schema.table`.
"""

import uuid
from fnmatch import fnmatchcase
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from metadata.entity_resolution.table_search import database_service_type_cache, search_cache
from metadata.generated.schema.entity.data.table import Table
from metadata.generated.schema.entity.services.databaseService import DatabaseService, DatabaseServiceType
from metadata.ingestion.lineage.models import ConnectionTypeDialectMapper, Dialect
from metadata.ingestion.source.database.dbt.metadata import DbtSource


def _table(schema: str, name: str) -> Table:
    return Table(id=uuid.uuid4(), name=name, columns=[], fullyQualifiedName=f"exasol_svc.default.{schema}.{name}")


CUSTOMERS_MODEL = _table("analytics", "customers")
RAW_CUSTOMERS = _table("raw", "customers")
RAW_ORDERS = _table("raw", "orders")
INGESTED_TABLES = (CUSTOMERS_MODEL, RAW_CUSTOMERS, RAW_ORDERS)


@pytest.fixture(autouse=True)
def clear_lookup_caches():
    for cache in (search_cache, database_service_type_cache):
        cache.clear()
    yield
    for cache in (search_cache, database_service_type_cache):
        cache.clear()


def _openmetadata() -> MagicMock:
    """An OpenMetadata client whose catalog holds one Exasol service and its tables."""

    def search(entity_type, fqn_search_string, **_):
        if entity_type is DatabaseService:
            return [SimpleNamespace(serviceType=DatabaseServiceType.Exasol)]
        pattern = fqn_search_string.lower()
        return [
            table
            for table in INGESTED_TABLES
            if entity_type is Table and fnmatchcase(table.fullyQualifiedName.root, pattern)
        ]

    metadata = MagicMock()
    metadata.es_search_from_fqn.side_effect = search
    metadata.get_by_name.return_value = None
    return metadata


def _dbt_source() -> DbtSource:
    config = {
        "type": "dbt",
        "serviceName": "exasol_svc",
        "sourceConfig": {
            "config": {
                "type": "DBT",
                "dbtConfigSource": {"dbtConfigType": "local", "dbtManifestFilePath": "/dbt/manifest.json"},
            }
        },
    }
    return DbtSource.create(config, _openmetadata())


def test_exasol_service_type_resolves_to_the_exasol_dialect():
    source = _dbt_source()

    assert source.lineage_connection_type == "Exasol"
    assert ConnectionTypeDialectMapper.dialect_of(source.lineage_connection_type) == Dialect.EXASOL


def test_compiled_model_sql_yields_lineage_from_its_source_tables():
    source = _dbt_source()
    compiled_sql = (
        "select c.id, count(o.id) as orders "
        "from raw.customers c left join raw.orders o on o.customer_id = c.id "
        "group by c.id"
    )
    data_model_link = SimpleNamespace(
        table_entity=CUSTOMERS_MODEL,
        datamodel=SimpleNamespace(sql=SimpleNamespace(root=compiled_sql), upstream=[]),
        parse_query_lineage=True,
        upstream_table_ids={},
    )

    results = list(source.create_dbt_query_lineage(data_model_link))

    edges = [result.right.lineage_request for result in results]
    assert {(edge.from_entity_fqn, edge.to_entity_fqn) for edge in edges} == {
        ("exasol_svc.default.raw.customers", "exasol_svc.default.analytics.customers"),
        ("exasol_svc.default.raw.orders", "exasol_svc.default.analytics.customers"),
    }
