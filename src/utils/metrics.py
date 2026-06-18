import time
from collections import defaultdict

class MetricsCollector:
    _instance = None

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(MetricsCollector, cls).__new__(cls, *args, **kwargs)
            cls._instance.metrics = defaultdict(int)
            cls._instance.latencies = defaultdict(list)
        return cls._instance

    def increment(self, name: str, count: int = 1):
        self.metrics[name] += count

    def record_latency(self, name: str, duration: float):
        self.latencies[name].append(duration)
        # Cap the history size to prevent memory leak
        if len(self.latencies[name]) > 1000:
            self.latencies[name].pop(0)

    def get_metrics(self) -> dict:
        summary = {}
        for name, count in self.metrics.items():
            summary[name] = count
            
        for name, vals in self.latencies.items():
            if vals:
                summary[f"{name}_avg_latency_ms"] = round((sum(vals) / len(vals)) * 1000, 3)
                summary[f"{name}_max_latency_ms"] = round(max(vals) * 1000, 3)
                summary[f"{name}_min_latency_ms"] = round(min(vals) * 1000, 3)
                summary[f"{name}_count"] = len(vals)
            else:
                summary[f"{name}_avg_latency_ms"] = 0.0
                summary[f"{name}_count"] = 0
        return summary

# Global instance
metrics_collector = MetricsCollector()
