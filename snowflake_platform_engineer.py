"""Snowflake platform engineering — schema management, RBAC, pipeline registry, data warehouse layer modelling."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class SchemaLayer(Enum):
    RAW = "raw"
    STAGING = "staging"
    INTERMEDIATE = "intermediate"
    MARTS = "marts"
    REPORTING = "reporting"


class PipelineStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"


class RbacRole(Enum):
    SYSADMIN = "sysadmin"
    DATA_ENGINEER = "data_engineer"
    DATA_ANALYST = "data_analyst"
    DATA_CONSUMER = "data_consumer"
    SECURITY_ADMIN = "security_admin"


class TableType(Enum):
    PERMANENT = "permanent"
    TRANSIENT = "transient"
    TEMPORARY = "temporary"
    EXTERNAL = "external"


@dataclass
class ColumnDefinition:
    name: str
    data_type: str
    nullable: bool = True
    is_primary_key: bool = False
    comment: Optional[str] = None

    def is_pk(self) -> bool:
        return self.is_primary_key


@dataclass
class SnowflakeTable:
    table_id: str
    name: str
    schema_layer: SchemaLayer
    database: str
    schema: str
    table_type: TableType = TableType.PERMANENT
    columns: list[ColumnDefinition] = field(default_factory=list)
    cluster_keys: list[str] = field(default_factory=list)

    def add_column(self, col: ColumnDefinition) -> None:
        self.columns.append(col)

    def primary_keys(self) -> list[str]:
        return [c.name for c in self.columns if c.is_pk()]

    def column_count(self) -> int:
        return len(self.columns)

    def is_clustered(self) -> bool:
        return len(self.cluster_keys) > 0

    def full_name(self) -> str:
        return f"{self.database}.{self.schema}.{self.name}"


@dataclass
class RbacGrant:
    grant_id: str
    role: RbacRole
    object_type: str
    object_name: str
    privilege: str

    def is_admin_grant(self) -> bool:
        return self.role in (RbacRole.SYSADMIN, RbacRole.SECURITY_ADMIN)


@dataclass
class PipelineRun:
    run_id: str
    pipeline_name: str
    source_layer: SchemaLayer
    target_layer: SchemaLayer
    status: PipelineStatus = PipelineStatus.PENDING
    rows_processed: int = 0
    error_message: Optional[str] = None

    def is_successful(self) -> bool:
        return self.status == PipelineStatus.SUCCEEDED

    def is_failed(self) -> bool:
        return self.status == PipelineStatus.FAILED

    def complete(self, rows: int) -> None:
        self.status = PipelineStatus.SUCCEEDED
        self.rows_processed = rows

    def fail(self, error: str) -> None:
        self.status = PipelineStatus.FAILED
        self.error_message = error


class SnowflakePlatformEngineer:
    """Manages Snowflake data platform: schema registry, RBAC grants, pipeline runs, warehouse layer modelling."""

    def __init__(self, platform_name: str):
        self.platform_name = platform_name
        self._tables: dict[str, SnowflakeTable] = {}
        self._grants: dict[str, RbacGrant] = {}
        self._pipeline_runs: list[PipelineRun] = []

    def register_table(self, table: SnowflakeTable) -> None:
        self._tables[table.table_id] = table

    def get_table(self, table_id: str) -> Optional[SnowflakeTable]:
        return self._tables.get(table_id)

    def tables_in_layer(self, layer: SchemaLayer) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.schema_layer == layer]

    def clustered_tables(self) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.is_clustered()]

    def add_grant(self, grant: RbacGrant) -> None:
        self._grants[grant.grant_id] = grant

    def grants_for_role(self, role: RbacRole) -> list[RbacGrant]:
        return [g for g in self._grants.values() if g.role == role]

    def admin_grants(self) -> list[RbacGrant]:
        return [g for g in self._grants.values() if g.is_admin_grant()]

    def record_pipeline_run(self, run: PipelineRun) -> None:
        self._pipeline_runs.append(run)

    def successful_runs(self) -> list[PipelineRun]:
        return [r for r in self._pipeline_runs if r.is_successful()]

    def failed_runs(self) -> list[PipelineRun]:
        return [r for r in self._pipeline_runs if r.is_failed()]

    def pipeline_success_rate(self) -> float:
        if not self._pipeline_runs:
            return 0.0
        return round(len(self.successful_runs()) / len(self._pipeline_runs) * 100, 1)

    def total_rows_processed(self) -> int:
        return sum(r.rows_processed for r in self.successful_runs())

    def platform_summary(self) -> dict:
        return {
            "platform": self.platform_name,
            "total_tables": len(self._tables),
            "total_grants": len(self._grants),
            "pipeline_runs": len(self._pipeline_runs),
            "success_rate_pct": self.pipeline_success_rate(),
            "total_rows_processed": self.total_rows_processed(),
        }
