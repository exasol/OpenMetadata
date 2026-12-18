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

from sqlalchemy import text

from ingestion.tests.integration.sources.database.exasol.base import (
    SCHEMA_COMMENT,
    SCHEMA_NAME,
    ExasolTestBase,
)
from metadata.ingestion.source.database.exasol.metadata import ExasolSource

SCHEMA_WITHOUT_COMMENT = "OPENMETADATA_NO_COMMENT_TEST"


class TestExasolSchemaComments(ExasolTestBase):
    def _source(self) -> ExasolSource:
        source = ExasolSource.__new__(ExasolSource)
        source.engine = self.engine
        source.set_schema_description_map()
        return source

    def test_schema_description(self):
        source = self._source()
        assert source.get_schema_description(SCHEMA_NAME.lower()) == SCHEMA_COMMENT

    def test_schema_without_comment_has_no_description(self):
        with self.engine.begin() as connection:
            connection.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_WITHOUT_COMMENT}"))

        schema_comment = self._source().get_schema_description(SCHEMA_WITHOUT_COMMENT.lower())
        assert schema_comment is None

    def test_unknown_schema_has_no_description(self):
        schema_comment = self._source().get_schema_description("no_such_schema")
        assert schema_comment is None
