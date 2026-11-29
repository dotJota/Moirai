"""Validate experiment settings and render the Kubernetes replica manifest."""

import json
import re


SERVICE = "benchmark-replicas"
REPLICA_PORT = 19001
CREEK_PORT = REPLICA_PORT + 1
PROTOCOLS = ("timestamp", "commit", "creek")
ADMIN_PORT = 8081
REPLICA_LIMITS = {
    "outbound_broadcast_bytes": (2_097_152, 67_108_864),
    "outbound_high_bytes": (65_536, 67_108_864),
    "outbound_resume_bytes": (32_768, 67_108_863),
    "outbound_quantum_bytes": (16_384, 1_048_576),
    "recovery_max_events": (128, 65_536),
    "recovery_max_bytes": (256 * 1024, 1024 * 1024),
}


def canonical_protocol(name):
    if name == "omega":
        return "commit"
    if name == "lamport":
        return "timestamp"
    return name


def integer(data, key, low, high):
    value = data[key]
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{key} must be an integer in [{low}, {high}]")
    return value


def keys(data, expected):
    if not isinstance(data, dict):
        raise ValueError("expected a JSON object")
    missing = expected - data.keys()
    extra = data.keys() - expected
    if missing or extra:
        raise ValueError(f"missing fields {sorted(missing)}, unknown fields {sorted(extra)}")


def validate(config):
    # Older experiment files remain unshaped unless explicitly configured.
    config = {**config, "network_limit": config.get("network_limit")}
    keys(config, {
        "simulation_name", "n_replicas", "protocol", "replica_image", "replica_settings",
        "workload", "sample_interval_ms", "network_interface", "grace_s",
        "startup_timeout_s", "drain_timeout_s", "fault_after_s", "network_limit",
    })
    name = config["simulation_name"]
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,119}", name):
        raise ValueError("simulation_name must be a portable directory name")
    replicas = integer(config, "n_replicas", 1, 65_536)
    protocol = canonical_protocol(config["protocol"])
    if protocol not in PROTOCOLS:
        raise ValueError(f"protocol must be one of {', '.join(PROTOCOLS)}")
    if not isinstance(config["replica_image"], str) or not config["replica_image"].strip():
        raise ValueError("replica_image must be a nonempty image reference")
    interface = config["network_interface"]
    if not isinstance(interface, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,15}", interface):
        raise ValueError("network_interface must name a Linux network interface")
    limit = config["network_limit"]
    if limit is not None:
        keys(limit, {"rate_kbit_s", "burst_bytes", "latency_ms", "tools_image"})
        integer(limit, "rate_kbit_s", 1, 1_000_000_000)
        integer(limit, "burst_bytes", 1, 2**32 - 1)
        integer(limit, "latency_ms", 1, 86_400_000)
        if not isinstance(limit["tools_image"], str) or not limit["tools_image"].strip():
            raise ValueError("network_limit.tools_image must be a nonempty image reference")
    integer(config, "sample_interval_ms", 1, 60_000)
    integer(config, "grace_s", 0, 86_400)
    integer(config, "startup_timeout_s", 1, 86_400)
    integer(config, "drain_timeout_s", 1, 86_400)
    settings = config["replica_settings"]
    if not isinstance(settings, dict):
        raise ValueError("replica_settings must be a JSON object")
    settings = {name: value for name, value in settings.items() if name not in {
        "broadcast_channel_capacity", "broadcast_pending_capacity", "recovery_queue_capacity",
    }}
    settings = {**{name: default for name, (default, _) in REPLICA_LIMITS.items()}, **settings}
    keys(settings, {"pull_interval_ms", "pull_peer_count", "noop_interval_ms", "event_timeout_ms"}
         | REPLICA_LIMITS.keys())
    for key in ("pull_interval_ms", "noop_interval_ms", "event_timeout_ms"):
        integer(settings, key, 1, 86_400_000)
    integer(settings, "pull_peer_count", 1, 65_535)
    for key, (_, maximum) in REPLICA_LIMITS.items():
        integer(settings, key, 1, maximum)
    integer(settings, "outbound_broadcast_bytes", 1024 * 1024 + 4, 64 * 1024 * 1024)
    if settings["outbound_resume_bytes"] >= settings["outbound_high_bytes"]:
        raise ValueError("outbound_resume_bytes must be smaller than outbound_high_bytes")
    workload = config["workload"]
    if not isinstance(workload, dict):
        raise ValueError("workload must be a JSON object")
    workload = {"operations_per_iteration": 32, "iteration_wait_ms": 1, **workload}
    keys(workload, {
        "rate_per_replica", "duration_s", "query_percent", "add_percent",
        "key_space", "queue_capacity", "seed", "operations_per_iteration", "iteration_wait_ms",
    })
    integer(workload, "rate_per_replica", 1, 1_000_000)
    duration = integer(workload, "duration_s", 1, 86_400)
    integer(workload, "query_percent", 0, 100)
    integer(workload, "add_percent", 0, 100)
    integer(workload, "key_space", 1, 2**32 - 1)
    integer(workload, "queue_capacity", 1, 1_000_000)
    integer(workload, "operations_per_iteration", 1, 1_000_000)
    integer(workload, "iteration_wait_ms", 1, 60_000)
    integer(workload, "seed", 0, 2**64 - 1)
    if config["fault_after_s"] is not None:
        if replicas < 2:
            raise ValueError("fault injection requires at least two replicas")
        integer(config, "fault_after_s", 1, duration - 1)
    return {**config, "protocol": protocol, "replica_settings": settings, "workload": workload}


def pod_name(replica_id):
    return f"benchmark-replica-{replica_id}"


def replica_config(config, index):
    replica = {
        "replica_id": index,
        "replica_name": pod_name(index),
        "listen_port": REPLICA_PORT,
        "http_port": ADMIN_PORT,
        "peers": [
            {"replica_id": peer, "address": f"{pod_name(peer)}.{SERVICE}:{REPLICA_PORT}"}
            for peer in range(config["n_replicas"]) if peer != index
        ],
        **config["replica_settings"],
    }
    return {
        "replica": replica,
        "peer_dns_timeout_s": config["startup_timeout_s"],
        **{key: config[key] for key in ("protocol", "workload", "sample_interval_ms", "network_interface")},
    }


def network_init_containers(config):
    limit = config.get("network_limit")
    if limit is None:
        return {}
    return {"initContainers": [{
        "name": "configure-bandwidth", "image": limit["tools_image"],
        "imagePullPolicy": "IfNotPresent",
        "securityContext": {
            "runAsNonRoot": False, "runAsUser": 0, "runAsGroup": 0,
            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"], "add": ["NET_ADMIN"]},
        },
        "command": ["tc"],
        "args": [
            "qdisc", "replace", "dev", config["network_interface"], "root", "tbf",
            "rate", f"{limit['rate_kbit_s']}kbit",
            "burst", str(limit["burst_bytes"]),
            "latency", f"{limit['latency_ms']}ms",
        ],
    }]}


def manifest(config):
    labels = {"app": "moirai-commit-benchmark"}
    replication_ports = [("replication", REPLICA_PORT)]
    if config["protocol"] == "creek":
        replication_ports.append(("creek", CREEK_PORT))
    objects = [{
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": SERVICE},
        "spec": {
            "clusterIP": "None", "publishNotReadyAddresses": True, "selector": labels,
            "ports": [{"name": name, "port": port} for name, port in replication_ports],
        },
    }]
    for index in range(config["n_replicas"]):
        name = pod_name(index)
        objects.extend([
            {
                "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name},
                "data": {"replica.json": json.dumps(replica_config(config, index))},
            },
            {
                "apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "labels": labels},
                "spec": {
                    **network_init_containers(config),
                    "hostname": name, "subdomain": SERVICE,
                    "restartPolicy": "Never", "terminationGracePeriodSeconds": 1,
                    "automountServiceAccountToken": False,
                    "securityContext": {
                        "runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "containers": [{
                        "name": "replica", "image": config["replica_image"],
                        "imagePullPolicy": "IfNotPresent",
                        "args": ["/etc/moirai/replica.json"],
                        "ports": [
                            {"name": name, "containerPort": port}
                            for name, port in [*replication_ports, ("admin", ADMIN_PORT)]
                        ],
                        "readinessProbe": {
                            "httpGet": {"path": "/api/health", "port": "admin"},
                            "periodSeconds": 2,
                        },
                        "securityContext": {
                            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"]},
                        },
                        "volumeMounts": [{"name": "config", "mountPath": "/etc/moirai", "readOnly": True}],
                    }],
                    "volumes": [{"name": "config", "configMap": {"name": name}}],
                },
            },
        ])
    return {"apiVersion": "v1", "kind": "List", "items": objects}
