"""Shared conventions for pipeline DAGs that run as pods in the ``jobs`` namespace."""
from __future__ import annotations

from datetime import timedelta

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

JOBS_NAMESPACE = "jobs"
REGISTRY = "registry.lan.hummingbirdlabs.dev"

DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


def image(name: str, tag: str) -> str:
    """Full image reference in the in-cluster registry. Pin ``tag`` per pipeline in its DAG file."""
    return f"{REGISTRY}/{name}:{tag}"


def pipeline_pod(
    task_id: str,
    image_ref: str,
    secret_name: str | list[str] | tuple[str, ...] | None = None,
    arguments: list[str] | None = None,
    image_pull_policy: str = "IfNotPresent",
    config_map_name: str | None = None,
    service_account_name: str | None = None,
    **kwargs,
) -> KubernetesPodOperator:
    """Pod that satisfies the ``restricted`` Pod Security level.

    Env comes from optional ``jobs`` Secret(s) (one name or a list; later ones win) and/or a ConfigMap. Pipelines that read their own secrets
    from Infisical use ``config_map_name`` (non-secret settings) plus a ``service_account_name`` whose
    token authenticates them to Infisical.
    """
    env_from = []
    secret_names = [secret_name] if isinstance(secret_name, str) else list(secret_name or [])
    for name in secret_names:
        env_from.append(k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=name)))
    if config_map_name:
        env_from.append(k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name=config_map_name)))
    return KubernetesPodOperator(
        task_id=task_id,
        namespace=JOBS_NAMESPACE,
        image=image_ref,
        image_pull_policy=image_pull_policy,
        arguments=arguments or [],
        env_from=env_from,
        service_account_name=service_account_name,
        # ndots=1: external names (api.ynab.com) must not hit the LAN wildcard search domain
        dns_config=k8s.V1PodDNSConfig(options=[k8s.V1PodDNSConfigOption(name="ndots", value="1")]),
        security_context=k8s.V1PodSecurityContext(
            run_as_non_root=True,
            run_as_user=10001,
            seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
        ),
        container_security_context=k8s.V1SecurityContext(
            allow_privilege_escalation=False, capabilities=k8s.V1Capabilities(drop=["ALL"])
        ),
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "50m", "memory": "128Mi"}, limits={"memory": "512Mi"}
        ),
        get_logs=True,
        on_finish_action="delete_pod",
        in_cluster=True,
        **kwargs,
    )
