"""Data pipeline quality — validation rules, reconciliation checks, pipeline monitoring, CI/CD gate management."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ValidationSeverity(Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class CheckResult(Enum):
    PASS = "pass"
    WARN = "warn"
    FAIL = "fail"
    SKIPPED = "skipped"


class CiCdStage(Enum):
    LINT = "lint"
    UNIT_TEST = "unit_test"
    INTEGRATION_TEST = "integration_test"
    DATA_QUALITY = "data_quality"
    DEPLOY = "deploy"
    SMOKE_TEST = "smoke_test"


class AlertSeverity(Enum):
    P1 = "p1"
    P2 = "p2"
    P3 = "p3"
    INFO = "info"


@dataclass
class ValidationRule:
    rule_id: str
    name: str
    table_name: str
    column_name: Optional[str]
    severity: ValidationSeverity
    description: str
    mandatory: bool = True

    def is_mandatory(self) -> bool:
        return self.mandatory

    def is_critical(self) -> bool:
        return self.severity == ValidationSeverity.CRITICAL


@dataclass
class ValidationResult:
    result_id: str
    rule_id: str
    table_name: str
    result: CheckResult
    rows_checked: int = 0
    rows_failed: int = 0
    error_message: Optional[str] = None

    def failure_rate_pct(self) -> float:
        if self.rows_checked == 0:
            return 0.0
        return round(self.rows_failed / self.rows_checked * 100, 2)

    def passed(self) -> bool:
        return self.result == CheckResult.PASS

    def failed(self) -> bool:
        return self.result == CheckResult.FAIL


@dataclass
class ReconciliationCheck:
    check_id: str
    source_table: str
    target_table: str
    source_row_count: int
    target_row_count: int
    tolerance_pct: float = 0.0

    def row_delta(self) -> int:
        return abs(self.source_row_count - self.target_row_count)

    def delta_pct(self) -> float:
        if self.source_row_count == 0:
            return 0.0
        return round(self.row_delta() / self.source_row_count * 100, 2)

    def is_reconciled(self) -> bool:
        return self.delta_pct() <= self.tolerance_pct


@dataclass
class CiCdGate:
    gate_id: str
    stage: CiCdStage
    pipeline_name: str
    result: CheckResult = CheckResult.SKIPPED
    duration_seconds: float = 0.0

    def is_passed(self) -> bool:
        return self.result == CheckResult.PASS

    def is_blocking(self) -> bool:
        return self.result == CheckResult.FAIL and self.stage in (
            CiCdStage.UNIT_TEST, CiCdStage.DATA_QUALITY, CiCdStage.INTEGRATION_TEST
        )

    def mark_passed(self, duration: float) -> None:
        self.result = CheckResult.PASS
        self.duration_seconds = duration

    def mark_failed(self) -> None:
        self.result = CheckResult.FAIL


@dataclass
class PlatformAlert:
    alert_id: str
    source: str
    severity: AlertSeverity
    message: str
    acknowledged: bool = False

    def acknowledge(self) -> None:
        self.acknowledged = True

    def is_critical(self) -> bool:
        return self.severity == AlertSeverity.P1

    def needs_attention(self) -> bool:
        return not self.acknowledged and self.severity in (AlertSeverity.P1, AlertSeverity.P2)


class DataPipelineQuality:
    """Manages pipeline validation rules, reconciliation checks, CI/CD gates, and platform alerts."""

    def __init__(self, platform_name: str):
        self.platform_name = platform_name
        self._rules: dict[str, ValidationRule] = {}
        self._results: dict[str, ValidationResult] = {}
        self._reconciliations: dict[str, ReconciliationCheck] = {}
        self._gates: dict[str, CiCdGate] = {}
        self._alerts: dict[str, PlatformAlert] = {}

    def register_rule(self, rule: ValidationRule) -> None:
        self._rules[rule.rule_id] = rule

    def get_rule(self, rule_id: str) -> Optional[ValidationRule]:
        return self._rules.get(rule_id)

    def mandatory_rules(self) -> list[ValidationRule]:
        return [r for r in self._rules.values() if r.is_mandatory()]

    def critical_rules(self) -> list[ValidationRule]:
        return [r for r in self._rules.values() if r.is_critical()]

    def rules_for_table(self, table_name: str) -> list[ValidationRule]:
        return [r for r in self._rules.values() if r.table_name == table_name]

    def record_result(self, result: ValidationResult) -> None:
        self._results[result.result_id] = result

    def get_result(self, result_id: str) -> Optional[ValidationResult]:
        return self._results.get(result_id)

    def failed_results(self) -> list[ValidationResult]:
        return [r for r in self._results.values() if r.failed()]

    def passed_results(self) -> list[ValidationResult]:
        return [r for r in self._results.values() if r.passed()]

    def overall_pass_rate(self) -> float:
        if not self._results:
            return 0.0
        return round(len(self.passed_results()) / len(self._results) * 100, 1)

    def add_reconciliation(self, check: ReconciliationCheck) -> None:
        self._reconciliations[check.check_id] = check

    def get_reconciliation(self, check_id: str) -> Optional[ReconciliationCheck]:
        return self._reconciliations.get(check_id)

    def unreconciled_checks(self) -> list[ReconciliationCheck]:
        return [c for c in self._reconciliations.values() if not c.is_reconciled()]

    def register_gate(self, gate: CiCdGate) -> None:
        self._gates[gate.gate_id] = gate

    def get_gate(self, gate_id: str) -> Optional[CiCdGate]:
        return self._gates.get(gate_id)

    def blocking_gates(self) -> list[CiCdGate]:
        return [g for g in self._gates.values() if g.is_blocking()]

    def gates_for_pipeline(self, pipeline_name: str) -> list[CiCdGate]:
        return [g for g in self._gates.values() if g.pipeline_name == pipeline_name]

    def pipeline_can_deploy(self, pipeline_name: str) -> bool:
        gates = self.gates_for_pipeline(pipeline_name)
        if not gates:
            return False
        return all(g.is_passed() for g in gates if g.stage != CiCdStage.DEPLOY)

    def raise_alert(self, alert: PlatformAlert) -> None:
        self._alerts[alert.alert_id] = alert

    def unacknowledged_critical_alerts(self) -> list[PlatformAlert]:
        return [a for a in self._alerts.values() if a.is_critical() and not a.acknowledged]

    def alerts_needing_attention(self) -> list[PlatformAlert]:
        return [a for a in self._alerts.values() if a.needs_attention()]

    def quality_summary(self) -> dict:
        return {
            "platform": self.platform_name,
            "validation_rules": len(self._rules),
            "mandatory_rules": len(self.mandatory_rules()),
            "critical_rules": len(self.critical_rules()),
            "validation_results": len(self._results),
            "failed_results": len(self.failed_results()),
            "overall_pass_rate": self.overall_pass_rate(),
            "unreconciled_checks": len(self.unreconciled_checks()),
            "blocking_gates": len(self.blocking_gates()),
            "critical_alerts": len(self.unacknowledged_critical_alerts()),
        }
