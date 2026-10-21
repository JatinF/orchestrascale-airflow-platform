"""A tenant cannot read or schedule another tenant's work."""

from pathlib import Path

import yaml
from fastapi.testclient import TestClient

from orchestrascale.api import create_app
from orchestrascale.cli import main
from orchestrascale.policy import authorize

ROOT = Path(__file__).resolve().parents[1]


def test_cross_tenant_and_concurrency_are_denied():
    denied = authorize(caller_tenant="team-a", target_tenant="team-b", cpu=1, memory_mb=512, active_runs=0)
    capped = authorize(caller_tenant="team-a", target_tenant="team-a", cpu=1, memory_mb=512, active_runs=4)
    quota = authorize(caller_tenant="team-a", target_tenant="team-a", cpu=32, memory_mb=512, active_runs=0)
    allowed = authorize(caller_tenant="team-a", target_tenant="team-a", cpu=1, memory_mb=512, active_runs=3)
    assert denied["reason"] == "tenant boundary"
    assert capped["reason"] == "concurrency cap"
    assert quota["reason"] == "resource quota"
    assert allowed["allow"] is True


def test_cost_api_hides_the_other_tenant():
    events = [
        {"tenant": "team-a", "requested_cpu": 1, "requested_memory_mb": 512, "runtime_seconds": 10},
        {"tenant": "team-b", "requested_cpu": 4, "requested_memory_mb": 2048, "runtime_seconds": 10},
    ]
    client = TestClient(create_app(events))
    missing = client.get("/v1/cost/team-b", headers={"Authorization": "Bearer dev-team-a"})
    own = client.get("/v1/cost/team-a", headers={"Authorization": "Bearer dev-team-a"})
    assert missing.status_code == 404
    assert own.status_code == 200
    assert set(own.json()["showback"]["tenants"]) == {"team-a"}
    assert client.get("/v1/cost/team-a").status_code == 401


def test_onboarding_stays_in_the_tenant_namespace(tmp_path):
    assert main(["onboard", "--tenant", "team-a", "--out", str(tmp_path)]) == 0
    text = (tmp_path / "team_a_onboarding.py").read_text(encoding="utf-8")
    assert "tenant_id='team-a'" in text
    assert "team-b" not in text


def test_rbac_and_network_policy_are_namespace_scoped():
    rbac = list(yaml.safe_load_all((ROOT / "kubernetes" / "rbac" / "tenant-team-a.yaml").read_text(encoding="utf-8")))
    role = rbac[0]
    assert role["kind"] == "Role"
    assert role["metadata"]["namespace"] == "tenant-team-a"
    blob = yaml.dump(role)
    assert "*" not in blob
    policy = yaml.safe_load((ROOT / "kubernetes" / "network-policies" / "tenant-default-deny.yaml").read_text(encoding="utf-8"))
    assert policy["metadata"]["namespace"] == "tenant-team-a"
    assert "Ingress" in policy["spec"]["policyTypes"]
