# Snowflake Azure Data Platform POC

Python proof-of-concept demonstrating cloud-native data platform engineering on Snowflake and Azure — built for a Platform Engineer role in investment and asset management.

## What This Demonstrates

- **Snowflake Platform Engineering** — schema layer modelling (RAW → STAGING → MARTS), RBAC grant management, pipeline run tracking, data warehouse structure
- **Azure Infrastructure Management** — Terraform resource registry, deployment plan management (create/update/destroy), service principal and identity configuration, environment promotion (DEV → TEST → STAGING → PROD)
- **Data Pipeline Quality** — validation rule engine, reconciliation checks with tolerance thresholds, CI/CD gate management, platform alert tracking

## Modules

### `snowflake_platform_engineer.py`
Snowflake platform management with:
- `SnowflakePlatformEngineer` — table registry, RBAC grants, pipeline run tracking, success rate calculation
- `SnowflakeTable` — 5-layer schema model (`RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`, `REPORTING`); cluster key management; column definitions with primary key tracking
- `RbacGrant` — role-based access grants across `SYSADMIN`, `DATA_ENGINEER`, `DATA_ANALYST`, `DATA_CONSUMER`, `SECURITY_ADMIN`
- `PipelineRun` — `PENDING → RUNNING → SUCCEEDED / FAILED / SKIPPED` lifecycle with row count tracking

### `azure_infra_manager.py`
Azure infrastructure-as-code management with:
- `AzureInfraManager` — resource registry, deployment plan store, service principal management, environment filtering
- `TerraformResource` — 8 Azure resource types (`RESOURCE_GROUP`, `STORAGE_ACCOUNT`, `KEY_VAULT`, `SERVICE_PRINCIPAL`, etc.); `PLANNED → PROVISIONING → RUNNING → FAILED → DESTROYED` state machine; tag management; dependency tracking
- `DeploymentPlan` — Terraform change tracking (`CREATE`, `UPDATE`, `DESTROY`, `NO_CHANGE`); destructive plan detection; change count summary
- `ServicePrincipal` — role assignment, scoping check, per-environment identity management

### `data_pipeline_quality.py`
Pipeline validation and CI/CD quality with:
- `DataPipelineQuality` — validation rule engine, reconciliation check store, CI/CD gates, platform alert management
- `ValidationRule` — `CRITICAL`/`HIGH`/`MEDIUM`/`LOW` severity; mandatory/optional classification; per-table rule sets
- `ReconciliationCheck` — source-to-target row count reconciliation with configurable tolerance percentage
- `CiCdGate` — 6-stage pipeline (`LINT`, `UNIT_TEST`, `INTEGRATION_TEST`, `DATA_QUALITY`, `DEPLOY`, `SMOKE_TEST`); blocking gate detection; deploy readiness check
- `PlatformAlert` — `P1`/`P2`/`P3`/`INFO` severity; acknowledgement workflow; attention prioritisation

## Quick Start

```python
from snowflake_platform_engineer import SnowflakePlatformEngineer, SnowflakeTable, PipelineRun
from snowflake_platform_engineer import SchemaLayer, TableType

platform = SnowflakePlatformEngineer("Investment DWH")

platform.register_table(SnowflakeTable(
    table_id="TBL001", name="fact_settlements",
    schema_layer=SchemaLayer.MARTS,
    database="INVESTMENT_DWH", schema="MARTS",
    table_type=TableType.PERMANENT,
    cluster_keys=["settlement_date"],
))

run = PipelineRun("RUN001", "staging_to_marts", SchemaLayer.STAGING, SchemaLayer.MARTS)
run.complete(rows=250000)
platform.record_pipeline_run(run)

print(platform.platform_summary())
```

```python
from azure_infra_manager import AzureInfraManager, TerraformResource, DeploymentPlan
from azure_infra_manager import AzureResourceType, DeploymentEnvironment, ResourceState, TerraformAction

infra = AzureInfraManager("DWH Azure Project")

infra.register_resource(TerraformResource(
    resource_id="RES001", name="rg-dwh-prod",
    resource_type=AzureResourceType.RESOURCE_GROUP,
    environment=DeploymentEnvironment.PROD,
    state=ResourceState.RUNNING,
))

plan = DeploymentPlan("PLAN001", DeploymentEnvironment.PROD)
plan.add_change("RES001", TerraformAction.NO_CHANGE)
plan.add_change("RES002", TerraformAction.CREATE)
infra.add_plan(plan)

print(infra.infrastructure_summary())
print(f"Destructive plans: {len(infra.destructive_plans())}")
```

```python
from data_pipeline_quality import DataPipelineQuality, ValidationRule, CiCdGate, ReconciliationCheck
from data_pipeline_quality import ValidationSeverity, CiCdStage, CheckResult

quality = DataPipelineQuality("Investment DWH")

quality.register_rule(ValidationRule(
    rule_id="VR001", name="Settlement Amount Not Null",
    table_name="fact_settlements", column_name="settlement_amount",
    severity=ValidationSeverity.CRITICAL,
    description="Settlement amount must not be null",
))

for stage in [CiCdStage.UNIT_TEST, CiCdStage.DATA_QUALITY]:
    gate = CiCdGate(f"G_{stage.value}", stage, "daily_pipeline")
    gate.mark_passed(12.0)
    quality.register_gate(gate)

print(f"Can deploy: {quality.pipeline_can_deploy('daily_pipeline')}")
print(quality.quality_summary())
```

## Running Tests

```bash
pip install pytest
pytest tests/test_snowflake_azure_platform_poc.py -v
```

**91 tests — all passing.**

## Requirements

- Python 3.10+
- `pytest` (tests only)
