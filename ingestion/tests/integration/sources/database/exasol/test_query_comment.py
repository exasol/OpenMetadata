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

from sqlalchemy import text

from ingestion.tests.integration.sources.database.exasol.base import (
    DB_PORT,
    SCHEMA_NAME,
    TABLE_NAME,
    ExasolTestBase,
    wait_for_system_table,
)
from metadata.generated.schema.entity.services.connections.database.exasolConnection import (
    ExasolConnection as ExasolConnectionConfig,
)
from metadata.generated.schema.entity.services.connections.database.exasolConnection import (
    Tls,
)
from metadata.ingestion.source.database.exasol.connection import ExasolConnection
from metadata.ingestion.source.database.exasol.queries import EXASOL_SQL_STATEMENT

OPENMETADATA_HEADER_PATTERN = '/* {"app": "OpenMetadata", %'


def audit_query(marker: str, extra_filter: str) -> str:
    return f"""
        SELECT s.sql_text "sql_text"
        FROM EXA_STATISTICS.EXA_DBA_AUDIT_SQL s
        WHERE s.sql_text LIKE '%{marker}%'
          AND s.sql_text NOT LIKE '%EXA_DBA_AUDIT_SQL%'
          AND s.command_name = 'SELECT'
          {extra_filter}
    """


def usage_query(marker: str) -> str:
    return EXASOL_SQL_STATEMENT.format(
        start_time="2000-01-01 00:00:00",
        end_time="2999-01-01 00:00:00",
        filters=(
            f"AND s.command_name = 'SELECT' AND s.sql_text LIKE '%{marker}%' "
            "AND s.sql_text NOT LIKE '%EXA_DBA_AUDIT_SQL%'"
        ),
        result_limit=10,
    )


# The audit and usage queries below mention the marker themselves, so they are excluded by their own table name.
class TestExasolQueryComment(ExasolTestBase):
    """A query run through the connector's engine is tagged, the audit log keeps the tag, and usage skips it."""

    def test_connector_queries_are_tagged_and_excluded_from_usage(self):
        connector = ExasolConnection(
            ExasolConnectionConfig(
                username="sys",
                password="exasol",
                hostPort=f"localhost:{DB_PORT}",
                tls=Tls.ignore_certificate,
            )
        )
        tagged_marker, untagged_marker = "query_comment_tagged", "query_comment_untagged"
        select = f"SELECT col_varchar AS {{marker}} FROM {SCHEMA_NAME}.{TABLE_NAME}"

        try:
            with connector.client.connect() as connection:
                connection.execute(text(select.format(marker=tagged_marker)))
            with self.engine.begin() as connection:
                connection.execute(text(select.format(marker=untagged_marker)))

            tagged = wait_for_system_table(
                self.engine,
                audit_query(tagged_marker, f"AND s.sql_text LIKE '{OPENMETADATA_HEADER_PATTERN}'"),
                expected_count=1,
            )
            untagged = wait_for_system_table(self.engine, audit_query(untagged_marker, ""), expected_count=1)
            assert not untagged[0]["sql_text"].startswith('/* {"app": "OpenMetadata"')
            assert tagged[0]["sql_text"].startswith('/* {"app": "OpenMetadata", "version": ')

            with self.engine.begin() as connection:
                usage_of_tagged = connection.execute(text(usage_query(tagged_marker))).mappings().all()
                usage_of_untagged = connection.execute(text(usage_query(untagged_marker))).mappings().all()

            assert usage_of_tagged == []
            assert [row["query_text"] for row in usage_of_untagged] == [select.format(marker=untagged_marker)]
        finally:
            connector.close()
