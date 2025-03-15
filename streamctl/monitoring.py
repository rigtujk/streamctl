"""
Monitoring and metrics collection for stream processing
"""
import time
import logging
from typing import Dict, List, Any, Optional, Callable
from dataclasses import dataclass, field
from collections import deque
from datetime import datetime, timedelta
import threading
import sys

logger = logging.getLogger(__name__)

@dataclass
class MetricSnapshot:
    """Point-in-time snapshot of metrics"""
    timestamp: float
    messages_per_second: float
    bytes_per_second: float
    error_rate: float
    lag: int
    consumer_count: int
    partition_count: int
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "messages_per_second": self.messages_per_second,
            "bytes_per_second": self.bytes_per_second,
            "error_rate": self.error_rate,
            "lag": self.lag,
            "consumer_count": self.consumer_count,
            "partition_count": self.partition_count
        }

@dataclass
class AlertRule:
    """Rule for triggering alerts"""
    name: str
    metric: str
    operator: str  # gt, lt, eq, gte, lte
    threshold: float
    duration_seconds: int = 60
    callback: Optional[Callable] = None
    
    def evaluate(self, value: float, duration: int) -> bool:
        """Evaluate if alert should trigger"""
        if duration < self.duration_seconds:
            return False
            
        if self.operator == "gt":
            return value > self.threshold
        elif self.operator == "lt":
            return value < self.threshold
        elif self.operator == "eq":
            return value == self.threshold
        elif self.operator == "gte":
            return value >= self.threshold
        elif self.operator == "lte":
            return value <= self.threshold
        return False

class MetricsCollector:
    """Collects and aggregates metrics from stream processing"""
    
    def __init__(self, retention_seconds: int = 3600):
        self.retention_seconds = retention_seconds
        self.snapshots: deque = deque(maxlen=retention_seconds)
        self.alert_rules: List[AlertRule] = []
        self.alert_states: Dict[str, Dict[str, Any]] = {}
        
    def record_snapshot(self, snapshot: MetricSnapshot):
        """Record a metric snapshot"""
        self.snapshots.append(snapshot)
        self._cleanup_old_snapshots()
        self._evaluate_alerts(snapshot)
        
    def _cleanup_old_snapshots(self):
        """Remove snapshots older than retention period"""
        cutoff = time.time() - self.retention_seconds
        while self.snapshots and self.snapshots[0].timestamp < cutoff:
            self.snapshots.popleft()
            
    def get_snapshots(self, start_time: Optional[float] = None, 
                     end_time: Optional[float] = None) -> List[MetricSnapshot]:
        """Get snapshots within time range"""
        if start_time is None:
            start_time = 0
        if end_time is None:
            end_time = time.time()
            
        return [s for s in self.snapshots 
                if start_time <= s.timestamp <= end_time]
                
    def get_average(self, metric: str, window_seconds: int = 60) -> float:
        """Calculate average value for a metric over time window"""
        cutoff = time.time() - window_seconds
        values = []
        
        for snapshot in self.snapshots:
            if snapshot.timestamp >= cutoff:
                values.append(getattr(snapshot, metric, 0))
                
        return sum(values) / len(values) if values else 0.0
        
    def get_percentile(self, metric: str, percentile: float, 
                      window_seconds: int = 60) -> float:
        """Calculate percentile for a metric"""
        cutoff = time.time() - window_seconds
        values = []
        
        for snapshot in self.snapshots:
            if snapshot.timestamp >= cutoff:
                values.append(getattr(snapshot, metric, 0))
                
        if not values:
            return 0.0
            
        values.sort()
        index = int(len(values) * percentile / 100)
        return values[min(index, len(values) - 1)]
        
    def add_alert_rule(self, rule: AlertRule):
        """Add an alert rule"""
        self.alert_rules.append(rule)
        self.alert_states[rule.name] = {
            "triggered": False,
            "trigger_time": None,
            "duration": 0
        }
        
    def _evaluate_alerts(self, snapshot: MetricSnapshot):
        """Evaluate all alert rules against current snapshot"""
        for rule in self.alert_rules:
            value = getattr(snapshot, rule.metric, 0)
            state = self.alert_states[rule.name]
            
            if rule.evaluate(value, state["duration"]):
                if not state["triggered"]:
                    state["triggered"] = True
                    state["trigger_time"] = snapshot.timestamp
                    logger.warning(f"Alert triggered: {rule.name}")
                    if rule.callback:
                        rule.callback(rule, value)
                state["duration"] += 1
            else:
                if state["triggered"]:
                    logger.info(f"Alert resolved: {rule.name}")
                state["triggered"] = False
                state["trigger_time"] = None
                state["duration"] = 0
                
    def create_monitor(self, client, resource: str) -> 'StreamMonitor':
        """Create a monitor for a specific stream"""
        return StreamMonitor(client, resource, self)

class StreamMonitor:
    """Monitors a specific stream and collects metrics"""
    
    def __init__(self, client, resource: str, collector: MetricsCollector):
        self.client = client
        self.resource = resource
        self.collector = collector
        self.running = False
        self.thread: Optional[threading.Thread] = None
        self.interval = 5
        self.metrics_to_display = None
        
    def start(self, interval: int = 5, metrics: Optional[List[str]] = None):
        """Start monitoring"""
        self.interval = interval
        self.metrics_to_display = metrics
        self.running = True
        self.thread = threading.Thread(target=self._monitor_loop)
        self.thread.daemon = True
        self.thread.start()
        
    def stop(self):
        """Stop monitoring"""
        self.running = False
        if self.thread:
            self.thread.join(timeout=5)
            
    def _monitor_loop(self):
        """Main monitoring loop"""
        while self.running:
            try:
                snapshot = self._collect_snapshot()
                self.collector.record_snapshot(snapshot)
            except Exception as e:
                logger.error(f"Error collecting metrics: {e}")
            time.sleep(self.interval)
            
    def _collect_snapshot(self) -> MetricSnapshot:
        """Collect current metrics snapshot"""
        # Simulated metrics collection
        return MetricSnapshot(
            timestamp=time.time(),
            messages_per_second=random.uniform(100, 1000),
            bytes_per_second=random.uniform(10000, 100000),
            error_rate=random.uniform(0, 5),
            lag=random.randint(0, 1000),
            consumer_count=random.randint(1, 10),
            partition_count=random.randint(1, 32)
        )
        
    def display_loop(self):
        """Display metrics in real-time"""
        try:
            while self.running:
                self._display_metrics()
                time.sleep(self.interval)
        except KeyboardInterrupt:
            pass
            
    def _display_metrics(self):
        """Display current metrics to console"""
        # Clear screen
        print("[2J[H")
        
        print(f"Stream Monitor - {self.resource}")
        print(f"Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("-" * 60)
        
        if not self.collector.snapshots:
            print("No metrics available yet...")
            return
            
        latest = self.collector.snapshots[-1]
        
        metrics_to_show = self.metrics_to_display or [
            "messages_per_second",
            "bytes_per_second",
            "error_rate",
            "lag",
            "consumer_count"
        ]
        
        for metric in metrics_to_show:
            value = getattr(latest, metric, 0)
            avg = self.collector.get_average(metric, 60)
            p95 = self.collector.get_percentile(metric, 95, 60)
            
            print(f"{metric:25s}: {value:10.2f} (avg: {avg:8.2f}, p95: {p95:8.2f})")
            
        print("-" * 60)
        print("Press Ctrl+C to stop monitoring")

class HealthChecker:
    """Checks health of stream processing components"""
    
    def __init__(self):
        self.checks: Dict[str, Callable] = {}
        
    def register_check(self, name: str, check_func: Callable):
        """Register a health check"""
        self.checks[name] = check_func
        
    def run_checks(self) -> Dict[str, Dict[str, Any]]:
        """Run all health checks"""
        results = {}
        
        for name, check_func in self.checks.items():
            try:
                start_time = time.time()
                result = check_func()
                duration = time.time() - start_time
                
                results[name] = {
                    "status": "healthy" if result else "unhealthy",
                    "duration_ms": duration * 1000,
                    "timestamp": time.time()
                }
            except Exception as e:
                results[name] = {
                    "status": "error",
                    "error": str(e),
                    "timestamp": time.time()
                }
                
        return results
        
    def is_healthy(self) -> bool:
        """Check if all components are healthy"""
        results = self.run_checks()
        return all(r["status"] == "healthy" for r in results.values())

class PerformanceAnalyzer:
    """Analyzes performance metrics and provides insights"""
    
    def __init__(self, collector: MetricsCollector):
        self.collector = collector
        
    def analyze_throughput(self, window_seconds: int = 300) -> Dict[str, Any]:
        """Analyze throughput patterns"""
        snapshots = self.collector.get_snapshots(
            start_time=time.time() - window_seconds
        )
        
        if not snapshots:
            return {"status": "no_data"}
            
        throughputs = [s.messages_per_second for s in snapshots]
        
        return {
            "average": sum(throughputs) / len(throughputs),
            "min": min(throughputs),
            "max": max(throughputs),
            "std_dev": self._calculate_std_dev(throughputs),
            "trend": self._calculate_trend(throughputs)
        }
        
    def analyze_errors(self, window_seconds: int = 300) -> Dict[str, Any]:
        """Analyze error patterns"""
        snapshots = self.collector.get_snapshots(
            start_time=time.time() - window_seconds
        )
        
        if not snapshots:
            return {"status": "no_data"}
            
        error_rates = [s.error_rate for s in snapshots]
        
        return {
            "average_error_rate": sum(error_rates) / len(error_rates),
            "max_error_rate": max(error_rates),
            "error_spikes": self._detect_spikes(error_rates),
            "trend": self._calculate_trend(error_rates)
        }
        
    def analyze_lag(self, window_seconds: int = 300) -> Dict[str, Any]:
        """Analyze consumer lag patterns"""
        snapshots = self.collector.get_snapshots(
            start_time=time.time() - window_seconds
        )
        
        if not snapshots:
            return {"status": "no_data"}
            
        lags = [s.lag for s in snapshots]
        
        return {
            "current_lag": lags[-1] if lags else 0,
            "average_lag": sum(lags) / len(lags),
            "max_lag": max(lags),
            "lag_growing": lags[-1] > sum(lags[:len(lags)//2]) / (len(lags)//2) if len(lags) > 1 else False
        }
        
    def _calculate_std_dev(self, values: List[float]) -> float:
        """Calculate standard deviation"""
        if not values:
            return 0.0
        mean = sum(values) / len(values)
        variance = sum((x - mean) ** 2 for x in values) / len(values)
        return variance ** 0.5
        
    def _calculate_trend(self, values: List[float]) -> str:
        """Calculate trend direction"""
        if len(values) < 2:
            return "stable"
            
        first_half = sum(values[:len(values)//2]) / (len(values)//2)
        second_half = sum(values[len(values)//2:]) / (len(values) - len(values)//2)
        
        diff_pct = ((second_half - first_half) / first_half * 100) if first_half > 0 else 0
        
        if diff_pct > 10:
            return "increasing"
        elif diff_pct < -10:
            return "decreasing"
        else:
            return "stable"
            
    def _detect_spikes(self, values: List[float], threshold: float = 2.0) -> int:
        """Detect number of spikes in values"""
        if len(values) < 3:
            return 0
            
        mean = sum(values) / len(values)
        std_dev = self._calculate_std_dev(values)
        
        if std_dev == 0:
            return 0
            
        spikes = 0
        for value in values:
            if abs(value - mean) > threshold * std_dev:
                spikes += 1
                
        return spikes

import random
