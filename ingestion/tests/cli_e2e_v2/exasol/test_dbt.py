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
"""Basic dbt check: a dbt model gets lineage from its source table on an ingested Exasol schema.

`dbt_manifest.json` comes from one real dbt-exasol run of a single model, `customer_names`,
over the baseline `customers` table, with the run's schema replaced by a placeholder.
"""

import json
from pathlib import Path

import pytest

from ..dbt_redshift.connector import indexed_table_query
from ..features.database.lineage import lineage_query
from ..features.database.pipelines import MetadataPipeline
from ..features.dbt.artifacts import DATABASE, SCHEMA
from ..features.dbt.checks import upstream_tables_are
from ..features.dbt.config import dbt_invocation
from ..runtime import expect
from .connector import EXASOL_DATABASE

MANIFEST_TEMPLATE = Path(__file__).parent / "dbt_manifest.json"
# The database dbt-exasol writes when the profile names none.
DBT_DATABASE = "DB"
SOURCE_TABLE = "customers"
MODEL = "customer_names"


def _assert_indexed(document) -> None:
    assert document is not None, "table not indexed yet"


@pytest.mark.e2e_contract("dbt.lineage")
def test_lineage(cli, exasol, tmp_path):
    """With `catalogMapping`, dbt finds the ingested tables and links the model to its source."""
    text = MANIFEST_TEMPLATE.read_text(encoding="utf-8")
    text = text.replace(SCHEMA, exasol.source.schema).replace(DATABASE, DBT_DATABASE)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(text, encoding="utf-8")
    model = json.loads(text)["nodes"][f"model.e2e_shop.{MODEL}"]
    exasol.source.execute(f"CREATE TABLE {model['relation_name']} AS {model['compiled_code']}")

    cli.run(exasol.invocation(MetadataPipeline()))
    # dbt resolves tables through search, so both must be indexed before it runs.
    for name in (SOURCE_TABLE, MODEL):
        query = indexed_table_query(exasol.om, exasol.table_fqn(name))
        expect.poll(query, timeout=60).satisfies(_assert_indexed)
    cli.run(
        dbt_invocation(
            service_name=exasol.service_name,
            config_source={"dbtConfigType": "local", "dbtManifestFilePath": str(manifest)},
            server=exasol.server,
            options={"catalogMapping": {DBT_DATABASE: EXASOL_DATABASE}},
        )
    )

    fqn = exasol.table_fqn(MODEL)
    upstream = frozenset({exasol.table_fqn(SOURCE_TABLE)})
    expect.poll(lineage_query(exasol.om, fqn)).satisfies(upstream_tables_are(fqn, upstream))
