import time

from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily


class NodeMetrics:
    def __init__(self, cache, node_id: str):
        self.cache = cache
        self.node_id = node_id

    def collect(self):
        self.cache.expire()
        labels = ["node_id"]
        values = [self.node_id]
        cpu = CounterMetricFamily("process_cpu_seconds", "Process CPU time", labels=labels)
        cpu.add_metric(values, time.process_time())
        yield cpu
        for name, description, value in (
            ("cache_live_bytes", "Unexpired entry bytes including estimated overhead", self.cache.live_bytes),
            ("cache_capacity_bytes", "Cache entry byte capacity", self.cache.max_bytes),
        ):
            metric = GaugeMetricFamily(name, description, labels=labels)
            metric.add_metric(values, value)
            yield metric
