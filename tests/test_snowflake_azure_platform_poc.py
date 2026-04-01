"""Tests for Snowflake Azure Data Platform POC — 90+ tests across all three modules."""

import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from snowflake_platform_engineer import (
    SnowflakePlatformEngineer, SnowflakeTable, ColumnDefinition, RbacGrant, PipelineRun,
    SchemaLayer, PipelineStatus, RbacRole, TableType,
)
from azure_infra_manager import (
    AzureInfraManager, TerraformResource, DeploymentPlan, ServicePrincipal,
    ResourceState, TerraformAction, AzureResourceType, DeploymentEnvironment,
)
from data_pipeline_quality import (
    DataPipelineQuality, ValidationRule, ValidationResult, ReconciliationCheck,
    CiCdGate, PlatformAlert, ValidationSeverity, CheckResult, CiCdStage, AlertSeverity,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def platform():
    return SnowflakePlatformEngineer("Investment DWH")


@pytest.fixture
def infra():
    return AzureInfraManager("DWH Azure Project")


@pytest.fixture
def quality():
    return DataPipelineQuality("Investment DWH")


@pytest.fixture
def table():
    return SnowflakeTable(
        table_id="TBL001", name="fact_settlements",
        schema_layer=SchemaLayer.MARTS,
        database="INVESTMENT_DWH", schema="MARTS",
        table_type=TableType.PERMANENT,
        cluster_keys=["settlement_date"],
    )


@pytest.fixture
def resource():
    return TerraformResource(
        resource_id="RES001", name="rg-dwh-prod",
        resource_type=AzureResourceType.RESOURCE_GROUP,
        environment=DeploymentEnvironment.PROD,
        state=ResourceState.RUNNING,
    )


@pytest.fixture
def validation_rule():
    return ValidationRule(
        rule_id="VR001", name="Settlement Amount Not Null",
        table_name="fact_settlements", column_name="settlement_amount",
        severity=ValidationSeverity.CRITICAL,
        description="Settlement amount must not be null",
    )


# ===========================================================================
# snowflake_platform_engineer.py
# ===========================================================================

class TestColumnDefinition:
    def test_is_pk_true(self):
        col = ColumnDefinition("id", "NUMBER", nullable=False, is_primary_key=True)
        assert col.is_pk() is True

    def test_is_pk_false(self):
        col = ColumnDefinition("name", "VARCHAR", nullable=True)
        assert col.is_pk() is False


class TestSnowflakeTable:
    def test_is_clustered_true(self, table):
        assert table.is_clustered() is True

    def test_is_clustered_false(self):
        t = SnowflakeTable("T2", "dim_fund", SchemaLayer.STAGING, "DB", "SCH")
        assert t.is_clustered() is False

    def test_full_name(self, table):
        assert table.full_name() == "INVESTMENT_DWH.MARTS.fact_settlements"

    def test_add_column(self, table):
        col = ColumnDefinition("settlement_amount", "NUMBER")
        table.add_column(col)
        assert table.column_count() == 1

    def test_primary_keys(self, table):
        table.add_column(ColumnDefinition("settlement_id", "NUMBER", is_primary_key=True))
        table.add_column(ColumnDefinition("amount", "NUMBER"))
        pks = table.primary_keys()
        assert "settlement_id" in pks
        assert "amount" not in pks

    def test_column_count(self, table):
        table.add_column(ColumnDefinition("col1", "VARCHAR"))
        table.add_column(ColumnDefinition("col2", "NUMBER"))
        assert table.column_count() == 2


class TestPipelineRun:
    def test_initial_status_pending(self):
        run = PipelineRun("R1", "raw_to_staging", SchemaLayer.RAW, SchemaLayer.STAGING)
        assert run.status == PipelineStatus.PENDING

    def test_complete(self):
        run = PipelineRun("R2", "staging_to_marts", SchemaLayer.STAGING, SchemaLayer.MARTS)
        run.complete(50000)
        assert run.is_successful() is True
        assert run.rows_processed == 50000

    def test_fail(self):
        run = PipelineRun("R3", "raw_to_staging", SchemaLayer.RAW, SchemaLayer.STAGING)
        run.fail("Schema mismatch on column settlement_date")
        assert run.is_failed() is True
        assert run.error_message is not None

    def test_is_successful_false(self):
        run = PipelineRun("R4", "pipe", SchemaLayer.RAW, SchemaLayer.STAGING)
        assert run.is_successful() is False


class TestRbacGrant:
    def test_is_admin_grant_sysadmin(self):
        grant = RbacGrant("G1", RbacRole.SYSADMIN, "TABLE", "MARTS.fact_settlements", "SELECT")
        assert grant.is_admin_grant() is True

    def test_is_admin_grant_security_admin(self):
        grant = RbacGrant("G2", RbacRole.SECURITY_ADMIN, "DATABASE", "INVESTMENT_DWH", "USAGE")
        assert grant.is_admin_grant() is True

    def test_is_admin_grant_false(self):
        grant = RbacGrant("G3", RbacRole.DATA_ANALYST, "TABLE", "MARTS.dim_fund", "SELECT")
        assert grant.is_admin_grant() is False


class TestSnowflakePlatformEngineer:
    def test_register_and_get_table(self, platform, table):
        platform.register_table(table)
        assert platform.get_table("TBL001") is table

    def test_get_table_missing(self, platform):
        assert platform.get_table("MISSING") is None

    def test_tables_in_layer(self, platform, table):
        platform.register_table(table)
        raw_table = SnowflakeTable("T2", "raw_trades", SchemaLayer.RAW, "DB", "RAW")
        platform.register_table(raw_table)
        marts = platform.tables_in_layer(SchemaLayer.MARTS)
        assert len(marts) == 1
        assert marts[0].table_id == "TBL001"

    def test_clustered_tables(self, platform, table):
        platform.register_table(table)
        unclustered = SnowflakeTable("T3", "dim_currency", SchemaLayer.STAGING, "DB", "STG")
        platform.register_table(unclustered)
        assert len(platform.clustered_tables()) == 1

    def test_add_and_get_grants(self, platform):
        grant = RbacGrant("G4", RbacRole.DATA_ENGINEER, "SCHEMA", "MARTS", "USAGE")
        platform.add_grant(grant)
        result = platform.grants_for_role(RbacRole.DATA_ENGINEER)
        assert len(result) == 1

    def test_admin_grants(self, platform):
        admin = RbacGrant("G5", RbacRole.SYSADMIN, "DATABASE", "DWH", "OWNERSHIP")
        analyst = RbacGrant("G6", RbacRole.DATA_ANALYST, "TABLE", "T", "SELECT")
        platform.add_grant(admin)
        platform.add_grant(analyst)
        assert len(platform.admin_grants()) == 1

    def test_pipeline_success_rate(self, platform):
        r1 = PipelineRun("R5", "p1", SchemaLayer.RAW, SchemaLayer.STAGING)
        r1.complete(1000)
        r2 = PipelineRun("R6", "p2", SchemaLayer.STAGING, SchemaLayer.MARTS)
        r2.fail("error")
        platform.record_pipeline_run(r1)
        platform.record_pipeline_run(r2)
        assert platform.pipeline_success_rate() == 50.0

    def test_pipeline_success_rate_empty(self, platform):
        assert platform.pipeline_success_rate() == 0.0

    def test_total_rows_processed(self, platform):
        r1 = PipelineRun("R7", "p1", SchemaLayer.RAW, SchemaLayer.STAGING)
        r1.complete(30000)
        r2 = PipelineRun("R8", "p2", SchemaLayer.STAGING, SchemaLayer.MARTS)
        r2.complete(25000)
        platform.record_pipeline_run(r1)
        platform.record_pipeline_run(r2)
        assert platform.total_rows_processed() == 55000

    def test_platform_summary_keys(self, platform):
        summary = platform.platform_summary()
        assert "platform" in summary
        assert "total_tables" in summary
        assert "pipeline_runs" in summary


# ===========================================================================
# azure_infra_manager.py
# ===========================================================================

class TestTerraformResource:
    def test_is_running_true(self, resource):
        assert resource.is_running() is True

    def test_is_running_false(self):
        r = TerraformResource("R2", "kv-dev", AzureResourceType.KEY_VAULT,
                               DeploymentEnvironment.DEV, ResourceState.PLANNED)
        assert r.is_running() is False

    def test_is_failed_true(self):
        r = TerraformResource("R3", "sa-staging", AzureResourceType.STORAGE_ACCOUNT,
                               DeploymentEnvironment.STAGING, ResourceState.FAILED)
        assert r.is_failed() is True

    def test_provision(self):
        r = TerraformResource("R4", "rg-dev", AzureResourceType.RESOURCE_GROUP,
                               DeploymentEnvironment.DEV, ResourceState.PLANNED)
        r.provision()
        assert r.state == ResourceState.RUNNING

    def test_destroy(self, resource):
        resource.destroy()
        assert resource.state == ResourceState.DESTROYED

    def test_add_tag(self, resource):
        resource.add_tag("environment", "prod")
        assert resource.tags["environment"] == "prod"

    def test_has_dependency_true(self):
        r = TerraformResource("R5", "sp-prod", AzureResourceType.SERVICE_PRINCIPAL,
                               DeploymentEnvironment.PROD, depends_on=["RES001"])
        assert r.has_dependency("RES001") is True

    def test_has_dependency_false(self, resource):
        assert resource.has_dependency("UNKNOWN") is False


class TestDeploymentPlan:
    def test_add_change_and_resources_to_create(self):
        plan = DeploymentPlan("PLAN001", DeploymentEnvironment.DEV)
        plan.add_change("RES001", TerraformAction.CREATE)
        plan.add_change("RES002", TerraformAction.NO_CHANGE)
        assert "RES001" in plan.resources_to_create()
        assert "RES002" not in plan.resources_to_create()

    def test_resources_to_destroy(self):
        plan = DeploymentPlan("PLAN002", DeploymentEnvironment.PROD)
        plan.add_change("OLD_RES", TerraformAction.DESTROY)
        assert "OLD_RES" in plan.resources_to_destroy()

    def test_is_destructive_true(self):
        plan = DeploymentPlan("PLAN003", DeploymentEnvironment.PROD)
        plan.add_change("RES", TerraformAction.DESTROY)
        assert plan.is_destructive() is True

    def test_is_destructive_false(self):
        plan = DeploymentPlan("PLAN004", DeploymentEnvironment.DEV)
        plan.add_change("RES", TerraformAction.CREATE)
        assert plan.is_destructive() is False

    def test_total_changes(self):
        plan = DeploymentPlan("PLAN005", DeploymentEnvironment.STAGING)
        plan.add_change("R1", TerraformAction.CREATE)
        plan.add_change("R2", TerraformAction.UPDATE)
        plan.add_change("R3", TerraformAction.NO_CHANGE)
        assert plan.total_changes() == 2


class TestServicePrincipal:
    def test_assign_role(self):
        sp = ServicePrincipal("SP001", "dwh-sp", "client-123", DeploymentEnvironment.PROD)
        sp.assign_role("Storage Blob Data Contributor")
        assert sp.has_role("Storage Blob Data Contributor") is True

    def test_assign_role_no_duplicate(self):
        sp = ServicePrincipal("SP002", "dwh-sp2", "client-456", DeploymentEnvironment.PROD)
        sp.assign_role("Contributor")
        sp.assign_role("Contributor")
        assert sp.roles.count("Contributor") == 1

    def test_is_scoped_true(self):
        sp = ServicePrincipal("SP003", "sp", "cid", DeploymentEnvironment.DEV,
                              roles=["Reader"])
        assert sp.is_scoped() is True

    def test_is_scoped_false(self):
        sp = ServicePrincipal("SP004", "sp", "cid", DeploymentEnvironment.DEV)
        assert sp.is_scoped() is False


class TestAzureInfraManager:
    def test_register_and_get_resource(self, infra, resource):
        infra.register_resource(resource)
        assert infra.get_resource("RES001") is resource

    def test_get_resource_missing(self, infra):
        assert infra.get_resource("MISSING") is None

    def test_resources_by_environment(self, infra, resource):
        infra.register_resource(resource)
        dev_res = TerraformResource("RES002", "rg-dev", AzureResourceType.RESOURCE_GROUP,
                                    DeploymentEnvironment.DEV, ResourceState.RUNNING)
        infra.register_resource(dev_res)
        prod = infra.resources_by_environment(DeploymentEnvironment.PROD)
        assert len(prod) == 1

    def test_resources_by_type(self, infra, resource):
        infra.register_resource(resource)
        kv = TerraformResource("RES003", "kv-prod", AzureResourceType.KEY_VAULT,
                                DeploymentEnvironment.PROD, ResourceState.RUNNING)
        infra.register_resource(kv)
        rgs = infra.resources_by_type(AzureResourceType.RESOURCE_GROUP)
        assert len(rgs) == 1

    def test_running_resources(self, infra, resource):
        infra.register_resource(resource)
        planned = TerraformResource("RES004", "planned", AzureResourceType.STORAGE_ACCOUNT,
                                    DeploymentEnvironment.DEV, ResourceState.PLANNED)
        infra.register_resource(planned)
        assert len(infra.running_resources()) == 1

    def test_failed_resources(self, infra):
        failed = TerraformResource("RES005", "failed-sa", AzureResourceType.STORAGE_ACCOUNT,
                                   DeploymentEnvironment.STAGING, ResourceState.FAILED)
        infra.register_resource(failed)
        assert len(infra.failed_resources()) == 1

    def test_add_and_get_plan(self, infra):
        plan = DeploymentPlan("PLAN001", DeploymentEnvironment.PROD)
        infra.add_plan(plan)
        assert infra.get_plan("PLAN001") is plan

    def test_plans_for_environment(self, infra):
        plan_prod = DeploymentPlan("P1", DeploymentEnvironment.PROD)
        plan_dev = DeploymentPlan("P2", DeploymentEnvironment.DEV)
        infra.add_plan(plan_prod)
        infra.add_plan(plan_dev)
        assert len(infra.plans_for_environment(DeploymentEnvironment.PROD)) == 1

    def test_destructive_plans(self, infra):
        safe = DeploymentPlan("P3", DeploymentEnvironment.DEV)
        safe.add_change("R1", TerraformAction.CREATE)
        destructive = DeploymentPlan("P4", DeploymentEnvironment.PROD)
        destructive.add_change("R2", TerraformAction.DESTROY)
        infra.add_plan(safe)
        infra.add_plan(destructive)
        assert len(infra.destructive_plans()) == 1

    def test_register_service_principal(self, infra):
        sp = ServicePrincipal("SP001", "dwh-sp", "cid", DeploymentEnvironment.PROD)
        infra.register_service_principal(sp)
        assert infra.get_service_principal("SP001") is sp

    def test_service_principals_for_env(self, infra):
        sp1 = ServicePrincipal("SP002", "sp-prod", "cid1", DeploymentEnvironment.PROD)
        sp2 = ServicePrincipal("SP003", "sp-dev", "cid2", DeploymentEnvironment.DEV)
        infra.register_service_principal(sp1)
        infra.register_service_principal(sp2)
        prod_sps = infra.service_principals_for_env(DeploymentEnvironment.PROD)
        assert len(prod_sps) == 1

    def test_infrastructure_summary_keys(self, infra):
        summary = infra.infrastructure_summary()
        assert "project" in summary
        assert "running_resources" in summary
        assert "destructive_plans" in summary


# ===========================================================================
# data_pipeline_quality.py
# ===========================================================================

class TestValidationRule:
    def test_is_mandatory_true(self, validation_rule):
        assert validation_rule.is_mandatory() is True

    def test_is_critical_true(self, validation_rule):
        assert validation_rule.is_critical() is True

    def test_is_critical_false(self):
        rule = ValidationRule("VR002", "Low Rule", "dim_fund", "name",
                              ValidationSeverity.LOW, "desc")
        assert rule.is_critical() is False


class TestValidationResult:
    def test_failure_rate_pct(self):
        res = ValidationResult("RES001", "VR001", "fact_settlements",
                               CheckResult.FAIL, rows_checked=1000, rows_failed=50)
        assert res.failure_rate_pct() == 5.0

    def test_failure_rate_zero_rows(self):
        res = ValidationResult("RES002", "VR001", "fact_settlements",
                               CheckResult.PASS, rows_checked=0)
        assert res.failure_rate_pct() == 0.0

    def test_passed_true(self):
        res = ValidationResult("RES003", "VR001", "tbl", CheckResult.PASS)
        assert res.passed() is True

    def test_failed_true(self):
        res = ValidationResult("RES004", "VR001", "tbl", CheckResult.FAIL)
        assert res.failed() is True


class TestReconciliationCheck:
    def test_row_delta(self):
        chk = ReconciliationCheck("RC001", "raw.tbl", "staging.tbl", 10000, 9950)
        assert chk.row_delta() == 50

    def test_delta_pct(self):
        chk = ReconciliationCheck("RC002", "raw.tbl", "staging.tbl", 10000, 9900)
        assert chk.delta_pct() == 1.0

    def test_is_reconciled_within_tolerance(self):
        chk = ReconciliationCheck("RC003", "a", "b", 10000, 9990, tolerance_pct=0.5)
        assert chk.is_reconciled() is True

    def test_is_reconciled_exceeds_tolerance(self):
        chk = ReconciliationCheck("RC004", "a", "b", 10000, 9500, tolerance_pct=1.0)
        assert chk.is_reconciled() is False

    def test_delta_pct_zero_source(self):
        chk = ReconciliationCheck("RC005", "a", "b", 0, 0)
        assert chk.delta_pct() == 0.0


class TestCiCdGate:
    def test_is_passed_true(self):
        gate = CiCdGate("G1", CiCdStage.UNIT_TEST, "pipeline_a")
        gate.mark_passed(15.0)
        assert gate.is_passed() is True

    def test_is_passed_false(self):
        gate = CiCdGate("G2", CiCdStage.UNIT_TEST, "pipeline_a")
        assert gate.is_passed() is False

    def test_is_blocking_true(self):
        gate = CiCdGate("G3", CiCdStage.DATA_QUALITY, "pipeline_b")
        gate.mark_failed()
        assert gate.is_blocking() is True

    def test_is_blocking_false_lint(self):
        gate = CiCdGate("G4", CiCdStage.LINT, "pipeline_c")
        gate.mark_failed()
        assert gate.is_blocking() is False

    def test_mark_passed_sets_duration(self):
        gate = CiCdGate("G5", CiCdStage.INTEGRATION_TEST, "pipeline_d")
        gate.mark_passed(45.5)
        assert gate.duration_seconds == 45.5


class TestPlatformAlert:
    def test_acknowledge(self):
        alert = PlatformAlert("A1", "snowflake", AlertSeverity.P1, "Pipeline failed")
        alert.acknowledge()
        assert alert.acknowledged is True

    def test_is_critical_true(self):
        alert = PlatformAlert("A2", "azure", AlertSeverity.P1, "Resource failed")
        assert alert.is_critical() is True

    def test_is_critical_false(self):
        alert = PlatformAlert("A3", "monitor", AlertSeverity.P3, "Minor issue")
        assert alert.is_critical() is False

    def test_needs_attention_true(self):
        alert = PlatformAlert("A4", "pipeline", AlertSeverity.P2, "Degraded")
        assert alert.needs_attention() is True

    def test_needs_attention_false_acknowledged(self):
        alert = PlatformAlert("A5", "pipeline", AlertSeverity.P1, "Critical", acknowledged=True)
        assert alert.needs_attention() is False


class TestDataPipelineQuality:
    def test_register_and_get_rule(self, quality, validation_rule):
        quality.register_rule(validation_rule)
        assert quality.get_rule("VR001") is validation_rule

    def test_mandatory_rules(self, quality, validation_rule):
        quality.register_rule(validation_rule)
        optional = ValidationRule("VR002", "Optional", "dim_fund", "col",
                                  ValidationSeverity.LOW, "desc", mandatory=False)
        quality.register_rule(optional)
        assert len(quality.mandatory_rules()) == 1

    def test_critical_rules(self, quality, validation_rule):
        quality.register_rule(validation_rule)
        high = ValidationRule("VR003", "High", "tbl", "col",
                              ValidationSeverity.HIGH, "desc")
        quality.register_rule(high)
        assert len(quality.critical_rules()) == 1

    def test_rules_for_table(self, quality, validation_rule):
        quality.register_rule(validation_rule)
        other = ValidationRule("VR004", "Other", "dim_fund", "id",
                               ValidationSeverity.MEDIUM, "desc")
        quality.register_rule(other)
        result = quality.rules_for_table("fact_settlements")
        assert len(result) == 1

    def test_record_and_get_result(self, quality):
        res = ValidationResult("RES001", "VR001", "tbl", CheckResult.PASS, 1000, 0)
        quality.record_result(res)
        assert quality.get_result("RES001") is res

    def test_failed_and_passed_results(self, quality):
        r_pass = ValidationResult("RES002", "VR001", "tbl", CheckResult.PASS)
        r_fail = ValidationResult("RES003", "VR002", "tbl", CheckResult.FAIL)
        quality.record_result(r_pass)
        quality.record_result(r_fail)
        assert len(quality.passed_results()) == 1
        assert len(quality.failed_results()) == 1

    def test_overall_pass_rate(self, quality):
        quality.record_result(ValidationResult("R1", "V1", "t", CheckResult.PASS))
        quality.record_result(ValidationResult("R2", "V2", "t", CheckResult.PASS))
        quality.record_result(ValidationResult("R3", "V3", "t", CheckResult.FAIL))
        assert quality.overall_pass_rate() == round(2/3 * 100, 1)

    def test_add_reconciliation_and_unreconciled(self, quality):
        reconciled = ReconciliationCheck("RC1", "a", "b", 1000, 999, tolerance_pct=1.0)
        not_reconciled = ReconciliationCheck("RC2", "c", "d", 1000, 900, tolerance_pct=1.0)
        quality.add_reconciliation(reconciled)
        quality.add_reconciliation(not_reconciled)
        assert len(quality.unreconciled_checks()) == 1

    def test_register_gate_and_blocking(self, quality):
        g = CiCdGate("G1", CiCdStage.DATA_QUALITY, "pipe_a")
        g.mark_failed()
        quality.register_gate(g)
        assert len(quality.blocking_gates()) == 1

    def test_pipeline_can_deploy_true(self, quality):
        for stage in [CiCdStage.UNIT_TEST, CiCdStage.INTEGRATION_TEST, CiCdStage.DATA_QUALITY]:
            gate = CiCdGate(f"G_{stage.value}", stage, "pipe_b")
            gate.mark_passed(10.0)
            quality.register_gate(gate)
        assert quality.pipeline_can_deploy("pipe_b") is True

    def test_pipeline_can_deploy_false(self, quality):
        gate = CiCdGate("G_fail", CiCdStage.DATA_QUALITY, "pipe_c")
        gate.mark_failed()
        quality.register_gate(gate)
        assert quality.pipeline_can_deploy("pipe_c") is False

    def test_pipeline_can_deploy_no_gates(self, quality):
        assert quality.pipeline_can_deploy("unknown_pipe") is False

    def test_raise_alert_and_critical(self, quality):
        alert = PlatformAlert("A1", "snowflake", AlertSeverity.P1, "Critical failure")
        quality.raise_alert(alert)
        assert len(quality.unacknowledged_critical_alerts()) == 1

    def test_alerts_needing_attention(self, quality):
        a1 = PlatformAlert("A2", "azure", AlertSeverity.P2, "Degraded")
        a2 = PlatformAlert("A3", "monitor", AlertSeverity.INFO, "Info only")
        quality.raise_alert(a1)
        quality.raise_alert(a2)
        assert len(quality.alerts_needing_attention()) == 1

    def test_quality_summary_keys(self, quality):
        summary = quality.quality_summary()
        assert "platform" in summary
        assert "validation_rules" in summary
        assert "blocking_gates" in summary
        assert "critical_alerts" in summary
