"""Azure infrastructure manager — Terraform resource modelling, resource group management, identity/RBAC, deployment plans."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ResourceState(Enum):
    PLANNED = "planned"
    PROVISIONING = "provisioning"
    RUNNING = "running"
    STOPPED = "stopped"
    FAILED = "failed"
    DESTROYED = "destroyed"


class TerraformAction(Enum):
    CREATE = "create"
    UPDATE = "update"
    DESTROY = "destroy"
    NO_CHANGE = "no_change"


class AzureResourceType(Enum):
    RESOURCE_GROUP = "resource_group"
    STORAGE_ACCOUNT = "storage_account"
    KEY_VAULT = "key_vault"
    SERVICE_PRINCIPAL = "service_principal"
    ROLE_ASSIGNMENT = "role_assignment"
    DATA_FACTORY = "data_factory"
    SYNAPSE_WORKSPACE = "synapse_workspace"
    VIRTUAL_NETWORK = "virtual_network"


class DeploymentEnvironment(Enum):
    DEV = "dev"
    TEST = "test"
    STAGING = "staging"
    PROD = "prod"


@dataclass
class TerraformResource:
    resource_id: str
    name: str
    resource_type: AzureResourceType
    environment: DeploymentEnvironment
    state: ResourceState = ResourceState.PLANNED
    tags: dict[str, str] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)

    def is_running(self) -> bool:
        return self.state == ResourceState.RUNNING

    def is_failed(self) -> bool:
        return self.state == ResourceState.FAILED

    def provision(self) -> None:
        self.state = ResourceState.RUNNING

    def destroy(self) -> None:
        self.state = ResourceState.DESTROYED

    def add_tag(self, key: str, value: str) -> None:
        self.tags[key] = value

    def has_dependency(self, resource_id: str) -> bool:
        return resource_id in self.depends_on


@dataclass
class DeploymentPlan:
    plan_id: str
    environment: DeploymentEnvironment
    changes: dict[str, TerraformAction] = field(default_factory=dict)

    def add_change(self, resource_id: str, action: TerraformAction) -> None:
        self.changes[resource_id] = action

    def resources_to_create(self) -> list[str]:
        return [r for r, a in self.changes.items() if a == TerraformAction.CREATE]

    def resources_to_destroy(self) -> list[str]:
        return [r for r, a in self.changes.items() if a == TerraformAction.DESTROY]

    def is_destructive(self) -> bool:
        return len(self.resources_to_destroy()) > 0

    def total_changes(self) -> int:
        return sum(1 for a in self.changes.values() if a != TerraformAction.NO_CHANGE)


@dataclass
class ServicePrincipal:
    sp_id: str
    display_name: str
    client_id: str
    environment: DeploymentEnvironment
    roles: list[str] = field(default_factory=list)

    def assign_role(self, role: str) -> None:
        if role not in self.roles:
            self.roles.append(role)

    def has_role(self, role: str) -> bool:
        return role in self.roles

    def is_scoped(self) -> bool:
        return len(self.roles) > 0


class AzureInfraManager:
    """Manages Azure infrastructure: Terraform resource registry, deployment plans, service principals, environment promotion."""

    def __init__(self, project_name: str):
        self.project_name = project_name
        self._resources: dict[str, TerraformResource] = {}
        self._plans: dict[str, DeploymentPlan] = {}
        self._service_principals: dict[str, ServicePrincipal] = {}

    def register_resource(self, resource: TerraformResource) -> None:
        self._resources[resource.resource_id] = resource

    def get_resource(self, resource_id: str) -> Optional[TerraformResource]:
        return self._resources.get(resource_id)

    def resources_by_environment(self, env: DeploymentEnvironment) -> list[TerraformResource]:
        return [r for r in self._resources.values() if r.environment == env]

    def resources_by_type(self, rtype: AzureResourceType) -> list[TerraformResource]:
        return [r for r in self._resources.values() if r.resource_type == rtype]

    def running_resources(self) -> list[TerraformResource]:
        return [r for r in self._resources.values() if r.is_running()]

    def failed_resources(self) -> list[TerraformResource]:
        return [r for r in self._resources.values() if r.is_failed()]

    def add_plan(self, plan: DeploymentPlan) -> None:
        self._plans[plan.plan_id] = plan

    def get_plan(self, plan_id: str) -> Optional[DeploymentPlan]:
        return self._plans.get(plan_id)

    def plans_for_environment(self, env: DeploymentEnvironment) -> list[DeploymentPlan]:
        return [p for p in self._plans.values() if p.environment == env]

    def destructive_plans(self) -> list[DeploymentPlan]:
        return [p for p in self._plans.values() if p.is_destructive()]

    def register_service_principal(self, sp: ServicePrincipal) -> None:
        self._service_principals[sp.sp_id] = sp

    def get_service_principal(self, sp_id: str) -> Optional[ServicePrincipal]:
        return self._service_principals.get(sp_id)

    def service_principals_for_env(self, env: DeploymentEnvironment) -> list[ServicePrincipal]:
        return [sp for sp in self._service_principals.values() if sp.environment == env]

    def infrastructure_summary(self) -> dict:
        return {
            "project": self.project_name,
            "total_resources": len(self._resources),
            "running_resources": len(self.running_resources()),
            "failed_resources": len(self.failed_resources()),
            "deployment_plans": len(self._plans),
            "destructive_plans": len(self.destructive_plans()),
            "service_principals": len(self._service_principals),
        }
