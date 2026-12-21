from collections.abc import Iterable
from typing import cast

from sqlalchemy import text
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy_exasol.base import EXADialect

from metadata.generated.schema.entity.services.connections.database.exasolConnection import (
    ExasolConnection,
)
from metadata.generated.schema.metadataIngestion.workflow import (
    Source as WorkflowSource,
)
from metadata.ingestion.api.steps import InvalidSourceException
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.ingestion.source.database.common_db_source import CommonDbSourceService
from metadata.ingestion.source.database.exasol.queries import EXASOL_GET_SCHEMA_COMMENTS
from metadata.utils.sqlalchemy_utils import (
    get_all_table_comments,
    get_all_table_ddls,
    get_table_ddl,
)

Inspector.get_all_table_ddls = get_all_table_ddls
Inspector.get_table_ddl = get_table_ddl
EXADialect.get_all_table_comments = get_all_table_comments  # pyright: ignore[reportAttributeAccessIssue]


class ExasolSource(CommonDbSourceService):
    @classmethod
    def create(cls, config_dict, metadata: OpenMetadata, pipeline_name: str | None = None):
        config: WorkflowSource = WorkflowSource.model_validate(config_dict)
        if config.serviceConnection is None:
            raise InvalidSourceException("Missing service connection")
        connection = cast(ExasolConnection, config.serviceConnection.root.config)  # noqa: TC006
        if not isinstance(connection, ExasolConnection):
            raise InvalidSourceException(f"Expected ExasolConnection, but got {connection}")
        return cls(config, metadata)

    def get_database_names(self) -> Iterable[str]:
        self.set_schema_description_map()
        yield from super().get_database_names()

    def set_schema_description_map(self) -> None:
        dialect = self.engine.dialect
        with self.engine.connect() as connection:
            get_multi_schema_comment = getattr(dialect, "get_multi_schema_comment", None)
            if get_multi_schema_comment is not None:
                comments = get_multi_schema_comment(connection)
                self.schema_desc_map = {schema: comment["text"] for schema, comment in comments.items()}
            else:
                # sqlalchemy-exasol < 7.3.0 (7.2.0 is the last release for Python < 3.11.5) has no schema comment reflection.
                rows = connection.execute(text(EXASOL_GET_SCHEMA_COMMENTS)).mappings()
                # EXA_ALL_SCHEMAS stores names as created (upper case); the inspector hands out normalized ones.
                self.schema_desc_map = {dialect.normalize_name(row["schema"]): row["comment"] for row in rows}

    def get_schema_description(self, schema_name: str) -> str | None:
        """Schema description from COMMENT ON SCHEMA, or None if the schema has no comment."""
        return self.schema_desc_map.get(schema_name) or None
