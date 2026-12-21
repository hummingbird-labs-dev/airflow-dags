"""Pod helper conventions (no cluster needed)."""
from common.k8s import JOBS_NAMESPACE, image, pipeline_pod


def test_image_reference():
    assert image("etl-x", "1.0.3") == "registry.lan.hummingbirdlabs.dev/etl-x:1.0.3"


def test_pipeline_pod_is_restricted_and_in_jobs_namespace():
    op = pipeline_pod("t", "img:1", secret_name="s", arguments=["sync"])
    assert op.namespace == JOBS_NAMESPACE == "jobs"
    assert op.security_context.run_as_non_root is True
    assert op.container_security_context.allow_privilege_escalation is False
    assert op.env_from[0].secret_ref.name == "s"


def test_pipeline_pod_infisical_style_uses_config_map_and_service_account():
    op = pipeline_pod("t", "img:1", config_map_name="cm", service_account_name="sa")
    assert len(op.env_from) == 1 and op.env_from[0].config_map_ref.name == "cm"
    assert op.service_account_name == "sa"


def test_pipeline_pod_accepts_several_secrets_in_order():
    op = pipeline_pod("t", "img:1", secret_name=["warehouse-db", "etl-x"])
    assert [e.secret_ref.name for e in op.env_from] == ["warehouse-db", "etl-x"]
