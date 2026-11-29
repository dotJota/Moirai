import copy
import json
from pathlib import Path
import unittest

from benchmark_config import REPLICA_LIMITS, manifest, replica_config, validate


class NetworkLimitTests(unittest.TestCase):
    def setUp(self):
        self.config = json.loads(Path(__file__).with_name('experiment_sample.json').read_text())

    def test_limits_apply_to_every_pod_without_privileging_replica(self):
        self.config['network_interface'] = 'net1'
        self.config['network_limit'].update(rate_kbit_s=2500, burst_bytes=65536, latency_ms=50)
        config = validate(self.config)
        resources = manifest(config)['items']
        pods = [item for item in resources if item['kind'] == 'Pod']
        self.assertEqual(len(pods), config['n_replicas'])
        for pod in pods:
            spec = pod['spec']
            init, = spec['initContainers']
            self.assertEqual(init['image'], config['network_limit']['tools_image'])
            self.assertEqual(init['command'], ['tc'])
            self.assertEqual(init['args'], [
                'qdisc', 'replace', 'dev', 'net1', 'root', 'tbf',
                'rate', '2500kbit', 'burst', '65536', 'latency', '50ms'])
            self.assertEqual(init['securityContext']['capabilities']['add'], ['NET_ADMIN'])
            self.assertFalse(init['securityContext']['runAsNonRoot'])
            replica, = spec['containers']
            self.assertEqual(replica['securityContext']['capabilities'], {'drop': ['ALL']})
            self.assertTrue(spec['securityContext']['runAsNonRoot'])
            self.assertEqual([p['containerPort'] for p in replica['ports']], [19001, 19002, 8081])
        for item in resources:
            if item['kind'] == 'ConfigMap':
                self.assertNotIn('network_limit', json.loads(item['data']['replica.json']))

    def test_old_and_disabled_configs_need_no_init_container(self):
        for remove in (True, False):
            config = copy.deepcopy(self.config)
            if remove:
                del config['network_limit']
            else:
                config['network_limit'] = None
            validated = validate(config)
            self.assertIsNone(validated['network_limit'])
            for item in manifest(validated)['items']:
                if item['kind'] == 'Pod':
                    self.assertNotIn('initContainers', item['spec'])

    def test_replica_queue_and_recovery_settings_default_and_pass_through(self):
        for key, (default, maximum) in REPLICA_LIMITS.items():
            with self.subTest(key=key):
                config = copy.deepcopy(self.config)
                if key == 'outbound_resume_bytes':
                    config['replica_settings']['outbound_high_bytes'] = REPLICA_LIMITS['outbound_high_bytes'][0]
                config['replica_settings'].pop(key, None)
                self.assertEqual(replica_config(validate(config), 0)['replica'][key], default)
                config['replica_settings'][key] = maximum
                if key == 'outbound_resume_bytes':
                    config['replica_settings']['outbound_high_bytes'] = maximum + 1
                self.assertEqual(replica_config(validate(config), 0)['replica'][key], maximum)
                for invalid in (0, True, maximum + 1):
                    config['replica_settings'][key] = invalid
                    with self.assertRaises(ValueError):
                        validate(config)

    def test_workload_batch_settings_default_and_pass_through(self):
        config = copy.deepcopy(self.config)
        workload = config["workload"]
        for key, default, limit in (("operations_per_iteration", 32, 1_000_000),
                                    ("iteration_wait_ms", 1, 60_000)):
            with self.subTest(key=key):
                workload.pop(key, None)
                self.assertEqual(replica_config(validate(config), 0)["workload"][key], default)
                workload[key] = 5
                self.assertEqual(replica_config(validate(config), 0)["workload"][key], 5)
                for invalid in (0, True, limit + 1):
                    workload[key] = invalid
                    with self.assertRaises(ValueError):
                        validate(config)
                workload[key] = default

    def test_rejects_invalid_limits(self):
        for key in ('rate_kbit_s', 'burst_bytes', 'latency_ms'):
            for value in (0, -1, True, 1.5, '10mbit', None):
                with self.subTest(key=key, value=value):
                    config = copy.deepcopy(self.config)
                    config['network_limit'][key] = value
                    with self.assertRaises(ValueError):
                        validate(config)
        for value in ({}, [], {'rate_kbit_s': 10000}, {**self.config['network_limit'], 'typo': 1},
                      {**self.config['network_limit'], 'tools_image': ''}):
            with self.subTest(value=value):
                config = {**self.config, 'network_limit': value}
                with self.assertRaises(ValueError):
                    validate(config)


if __name__ == '__main__':
    unittest.main()
