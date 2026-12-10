from pathlib import Path

import yaml


def test_deployment_contains_only_the_basic_resources():
    root = Path(__file__).resolve().parents[1] / "deploy" / "kubernetes"
    resources = [resource for path in root.glob("*.yaml") for resource in yaml.safe_load_all(path.read_text())]
    assert sorted(resource["kind"] for resource in resources) == [
        "ConfigMap", "Deployment", "Namespace", "Service", "Service", "StatefulSet",
    ]
    statefulset = next(resource["spec"] for resource in resources if resource["kind"] == "StatefulSet")
    assert statefulset["selector"]["matchLabels"] == {"app": "cache-node"}
    assert statefulset["template"]["spec"]["automountServiceAccountToken"] is False
    service = next(resource["spec"] for resource in resources if resource["metadata"]["name"] == "cache-nodes"
                   and resource["kind"] == "Service")
    assert service["clusterIP"] == "None"
    configmap = next(resource for resource in resources if resource["kind"] == "ConfigMap")
    scrape = yaml.safe_load(configmap["data"]["prometheus.yml"])["scrape_configs"][0]
    assert scrape["job_name"] == "cache-nodes"
    assert scrape["dns_sd_configs"][0]["port"] == 8000
