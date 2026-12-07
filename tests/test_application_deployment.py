"""API và dashboard dùng Secret có sẵn, chạy ở node serving và chỉ lộ ra ngoài qua Traefik."""

import json
import runpy
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
RENDER = runpy.run_path(str(ROOT / "infra/scripts/render_processing.py"))["render"]
IMAGES = {name: f"ghcr.io/test/{name}@sha256:" + "a" * 64 for name in ("spark", "crawler", "app")}


def load(path: str) -> list[dict]:
    return list(yaml.safe_load_all((ROOT / path).read_text(encoding="utf-8")))


@pytest.fixture
def objects():
    return load("k8s/base/application/application.yaml")


def test_renderer_pins_the_app_image_and_pull_secret(objects):
    rendered = RENDER(objects, IMAGES, "registry")
    deployments = [obj for obj in rendered if obj["kind"] == "Deployment"]
    assert {obj["metadata"]["name"] for obj in deployments} == {"vietpulse-api", "vietpulse-dashboard"}
    for deployment in deployments:
        pod = deployment["spec"]["template"]["spec"]
        assert pod["containers"][0]["image"] == IMAGES["app"]
        assert pod["imagePullSecrets"] == [{"name": "registry"}]


def test_renderer_requires_the_app_image():
    with pytest.raises(ValueError, match="published"):
        RENDER([], {"spark": IMAGES["spark"], "crawler": IMAGES["crawler"]})


def test_pods_run_unprivileged_on_the_serving_node_without_embedded_credentials(objects):
    assert not any(obj["kind"] == "Secret" for obj in objects)
    for deployment in [obj for obj in objects if obj["kind"] == "Deployment"]:
        pod = deployment["spec"]["template"]["spec"]
        assert pod["nodeSelector"] == {"vietpulse.io/serving": "true"}
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert pod["automountServiceAccountToken"] is False


def test_only_ingress_exposes_services(objects):
    services = {obj["metadata"]["name"]: obj for obj in objects if obj["kind"] == "Service"}
    assert all(service["spec"].get("type", "ClusterIP") == "ClusterIP" for service in services.values())
    for ingress in [obj for obj in objects if obj["kind"] == "Ingress"]:
        for path in ingress["spec"]["rules"][0]["http"]["paths"]:
            assert path["backend"]["service"]["name"] in services


def test_speed_layer_loads_the_model_packaged_in_the_image():
    applications = load("k8s/base/processing/applications.yaml")[0]["items"]
    speed = next(app for app in applications if app["metadata"]["name"] == "speed-sentiment")
    arguments = speed["spec"]["arguments"]
    model_dir = arguments[arguments.index("--sentiment-model-dir") + 1]
    dockerfile = (ROOT / "docker/spark-k3s/Dockerfile").read_text(encoding="utf-8")
    assert f"COPY --from=sentiment /model {model_dir}" in dockerfile


def test_grafana_dashboard_is_valid_and_every_panel_has_a_query():
    dashboard = json.loads((ROOT / "k8s/base/monitoring/vietpulse-dashboard.json").read_text("utf-8"))
    panels = [panel for panel in dashboard["panels"] if panel["type"] != "row"]
    assert panels
    assert all(target["expr"] for panel in panels for target in panel["targets"])
    assert len({panel["id"] for panel in panels}) == len(panels)
    kustomization = load("k8s/base/monitoring/kustomization.yaml")[0]
    assert kustomization["configMapGenerator"][0]["files"] == ["vietpulse-dashboard.json"]
