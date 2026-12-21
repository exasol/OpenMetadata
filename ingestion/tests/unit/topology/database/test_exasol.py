#  Copyright 2025 Collate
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
Test Exasol using the topology
"""

from datetime import datetime
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock, patch

from sqlalchemy import event, text

from metadata.generated.schema.entity.services.connections.database.exasolConnection import (
    ExasolConnection,
)
from metadata.generated.schema.metadataIngestion.workflow import (
    OpenMetadataWorkflowConfig,
)
from metadata.ingestion.connections.builders import create_generic_db_connection
from metadata.ingestion.source.database.common_db_source import CommonDbSourceService
from metadata.ingestion.source.database.exasol.metadata import ExasolSource
from metadata.ingestion.source.database.exasol.queries import (
    EXASOL_GET_SCHEMA_COMMENTS,
    EXASOL_SQL_STATEMENT,
)
from metadata.ingestion.source.database.exasol.usage import ExasolUsageSource

mock_exasol_config = {
    "source": {
        "type": "exasol",
        "serviceName": "local_exasol1",
        "serviceConnection": {
            "config": {
                "type": "Exasol",
                "username": "username",
                "password": "password",
                "hostPort": "localhost:8563",
                "tls": "disable-tls",
            }
        },
        "sourceConfig": {
            "config": {
                "type": "DatabaseMetadata",
            }
        },
    },
    "sink": {
        "type": "metadata-rest",
        "config": {},
    },
    "workflowConfig": {
        "openMetadataServerConfig": {
            "hostPort": "http://localhost:8585/api",
            "authProvider": "openmetadata",
            "securityConfig": {"jwtToken": "exasol"},
        }
    },
}


class ExasolUnitTest(TestCase):
    @patch("metadata.ingestion.source.database.common_db_source.CommonDbSourceService.test_connection")
    def setUp(self, test_connection) -> None:
        test_connection.return_value = False
        self.config = OpenMetadataWorkflowConfig.model_validate(mock_exasol_config)
        self.exasol_source = ExasolSource.create(
            mock_exasol_config["source"],
            self.config.workflowConfig.openMetadataServerConfig,
        )

    @patch("sqlalchemy.engine.base.Engine")
    @patch("metadata.ingestion.source.database.common_db_source.CommonDbSourceService.connection")
    def test_close_connection(self, engine, connection):
        connection.return_value = True
        self.exasol_source.close()


class ExasolUsageTest(TestCase):
    def setUp(self):
        self.usage_source = ExasolUsageSource.__new__(ExasolUsageSource)
        self.usage_source.sql_stmt = EXASOL_SQL_STATEMENT
        self.usage_source.filters = ""
        self.usage_source.source_config = SimpleNamespace(resultLimit=250, filterCondition=None)

    def test_get_sql_statement(self):
        sql = self.usage_source.get_sql_statement(
            start_time=datetime(2025, 1, 1, 0, 0, 0),
            end_time=datetime(2025, 1, 2, 0, 0, 0),
        )

        assert "EXA_STATISTICS.EXA_DBA_AUDIT_SQL" in sql
        assert '"aborted"' not in sql
        assert "LIMIT 250" in sql
        assert "CONVERT_TZ(TO_TIMESTAMP('2025-01-01 00:00:00'), 'UTC', DBTIMEZONE)" in sql
        assert "CONVERT_TZ(TO_TIMESTAMP('2025-01-02 00:00:00'), 'UTC', DBTIMEZONE)" in sql


class ExasolSchemaDescriptionTest(TestCase):
    """The source loads all schema comments in one query and serves descriptions from that map."""

    def setUp(self):
        self.source = ExasolSource.__new__(ExasolSource)
        self.source.engine = MagicMock()
        self.dialect = self.source.engine.dialect

    def load(self, comments):
        # The dialect already normalizes names, so the keys are what the inspector hands out.
        self.dialect.get_multi_schema_comment.return_value = {
            schema: {"text": text} for schema, text in comments.items()
        }
        self.source.set_schema_description_map()

    def test_comment_becomes_the_description_under_the_inspector_name(self):
        self.load({"retail": "Retail data"})

        assert self.source.get_schema_description("retail") == "Retail data"

    def test_one_query_serves_all_schemas(self):
        self.dialect.get_multi_schema_comment.return_value = {
            "retail": {"text": "Retail data"},
            "staging": {"text": "Staging data"},
        }

        with patch.object(CommonDbSourceService, "get_database_names", return_value=iter(["db1", "db2"])):
            databases = list(self.source.get_database_names())
            descriptions = [self.source.get_schema_description(schema) for schema in ("retail", "staging", "retail")]

        assert databases == ["db1", "db2"]
        assert descriptions == ["Retail data", "Staging data", "Retail data"]
        self.dialect.get_multi_schema_comment.assert_called_once()

    def test_schema_without_comment_has_no_description(self):
        self.load({"staging": None})

        assert self.source.get_schema_description("staging") is None

    def test_empty_comment_has_no_description(self):
        self.load({"empty": ""})

        assert self.source.get_schema_description("empty") is None

    def test_unknown_schema_has_no_description(self):
        self.load({})

        assert self.source.get_schema_description("missing") is None


class ExasolSchemaDescriptionFallbackTest(TestCase):
    """Without sqlalchemy-exasol >= 7.3.0 (Python < 3.11.5) the source reads EXA_ALL_SCHEMAS itself."""

    def setUp(self):
        self.source = ExasolSource.__new__(ExasolSource)
        self.source.engine = MagicMock()
        dialect = self.source.engine.dialect
        del dialect.get_multi_schema_comment
        dialect.normalize_name.side_effect = str.lower
        self.connection = self.source.engine.connect.return_value.__enter__.return_value

    def load(self, rows):
        self.connection.execute.return_value.mappings.return_value = rows
        self.source.set_schema_description_map()

    def test_comment_becomes_the_description_under_the_inspector_name(self):
        self.load([{"schema": "RETAIL", "comment": "Retail data"}, {"schema": "STAGING", "comment": None}])

        assert self.source.get_schema_description("retail") == "Retail data"
        assert self.source.get_schema_description("staging") is None
        (statement,) = self.connection.execute.call_args.args
        assert str(statement) == EXASOL_GET_SCHEMA_COMMENTS

    def test_empty_comment_has_no_description(self):
        self.load([{"schema": "EMPTY", "comment": ""}])

        assert self.source.get_schema_description("empty") is None


def test_exasol_connection_supports_profiler():
    """The UI and AutoPilot offer Profiler and Auto Classification only for a connection with supportsProfiler."""
    connection = ExasolConnection(username="username", password="password", hostPort="localhost:8563")

    assert connection.supportsProfiler


def test_exasol_engine_tags_statements_with_the_openmetadata_header():
    """Without supportsQueryComment the engine builder attaches no listener; exasol/queries.py filters this exact header."""
    connection = ExasolConnection(username="username", password="password", hostPort="localhost:8563")
    engine = create_generic_db_connection(connection, lambda _: "sqlite://", lambda _: {})
    executed = []
    event.listen(engine, "before_cursor_execute", lambda _c, _cur, statement, *_: executed.append(statement))

    with engine.connect() as sqlite_connection:
        sqlite_connection.execute(text("SELECT 1"))

    assert len(executed) == 1
    assert executed[0].startswith('/* {"app": "OpenMetadata", "version": ')
    assert executed[0].endswith("*/\nSELECT 1")
