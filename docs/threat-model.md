# Threat model

The assets in this repository are synthetic. Tenants are `team-a` and `team-b`. There is no customer dataset, no private key, and no cloud credential. Account `000000000000` in Terraform is a placeholder.

## Boundaries that the code enforces

| Boundary | Behavior |
| --- | --- |
| Tenant identity | `authorize` allows a call only when `caller_tenant` equals `target_tenant` and the tenant is in the quota file |
| API tenant | `/v1/cost/{tenant}` reads the tenant from `dev-team-a` or `dev-team-b`. A missing bearer token returns 401. A token for the other tenant returns 404 |
| Operator templates | `OrchestraScaleJobOperator.template_fields` is empty, so a rendered field cannot replace `tenant_id` |
| Usage ledger | `read_usage` can filter by tenant. The API showback filters to the caller before `showback` |
| Onboarding role | The CLI returns a Role with `get`, `list`, and `watch` on `pods` and `pods/log` |
| Kubernetes Role | `kubernetes/rbac/tenant-team-a.yaml` is the same verb set, plus a ResourceQuota. It is unapplied |
| Network policy | `kubernetes/network-policies/tenant-default-deny.yaml` denies ingress and egress, then allows same-namespace traffic and DNS. It is unapplied |
| Spark manifest | `validate_spark_application` requires a `tenant-` namespace and an `orchestrascale.io/tenant` label on the driver |

A task payload that names a tenant is not accepted as proof of access. Callers pass the tenant copied from the token or from the DAG owner.

## Credentials in the tree

| Value | Where | Class |
| --- | --- | --- |
| `local-demo-only` | Compose, local Airflow cfg | Fixture password for a database that has not been started here |
| Fernet fixture | `docker-compose.yml` | Fixture so two containers would share a key. Replace it before any shared use |
| `dev-team-a`, `dev-team-b` | `platform/orchestrascale/api.py` | Fixture tokens. A deployment replaces the map |
| Helm values | `kubernetes/airflow/values.yaml` | No password field |

## Out of scope for the current evidence

Karpenter node provisioning, EKS IAM, Spark Operator RBAC, and a live admission controller have not been exercised. The sketches avoid `Action: "*"`, `Resource: "*"`, access-key identifiers, and private keys. Publishing this repository does not review a change to Apache Airflow, Karpenter, or Argo CD.
