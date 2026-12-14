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
