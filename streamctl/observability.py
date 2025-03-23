"""
Observability and tracing for stream processing
"""
import time
import logging
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, field
from contextlib import contextmanager
import threading

logger = logging.getLogger(__name__)

@dataclass
class Span:
    """Distributed tracing span"""
    trace_id: str
    span_id: str
    parent_span_id: Optional[str]
    operation_name: str
    start_time: float
    end_time: Optional[float] = None
    tags: Dict[str, Any] = field(default_factory=dict)
    logs: List[Dict[str, Any]] = field(default_factory=list)
    
    def finish(self):
        """Finish the span"""
        self.end_time = time.time()
        
    def duration_ms(self) -> float:
        """Get span duration in milliseconds"""
        if self.end_time:
            return (self.end_time - self.start_time) * 1000
        return 0.0
        
    def add_tag(self, key: str, value: Any):
        """Add tag to span"""
        self.tags[key] = value
        
    def log_event(self, event: str, payload: Optional[Dict[str, Any]] = None):
        """Log event in span"""
        self.logs.append({
            "timestamp": time.time(),
            "event": event,
            "payload": payload or {}
        })

class Tracer:
    """Distributed tracer"""
    
    def __init__(self):
        self.spans: List[Span] = []
        self.active_spans: Dict[str, Span] = {}
        self.trace_context = threading.local()
        
    def start_span(self, operation_name: str, parent_span_id: Optional[str] = None) -> Span:
        """Start a new span"""
        import uuid
        
        trace_id = getattr(self.trace_context, 'trace_id', str(uuid.uuid4()))
        span_id = str(uuid.uuid4())
        
        if not hasattr(self.trace_context, 'trace_id'):
            self.trace_context.trace_id = trace_id
            
        span = Span(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=parent_span_id,
            operation_name=operation_name,
            start_time=time.time()
        )
        
        self.spans.append(span)
        self.active_spans[span_id] = span
        
        return span
        
    def finish_span(self, span: Span):
        """Finish a span"""
        span.finish()
        if span.span_id in self.active_spans:
            del self.active_spans[span.span_id]
            
    @contextmanager
    def trace(self, operation_name: str):
        """Context manager for tracing"""
        span = self.start_span(operation_name)
        try:
            yield span
        except Exception as e:
            span.add_tag("error", True)
            span.log_event("exception", {"message": str(e)})
            raise
        finally:
            self.finish_span(span)
            
    def get_trace(self, trace_id: str) -> List[Span]:
        """Get all spans for a trace"""
        return [s for s in self.spans if s.trace_id == trace_id]

class MetricsCollector:
    """Collects application metrics"""
    
    def __init__(self):
        self.counters: Dict[str, int] = {}
        self.gauges: Dict[str, float] = {}
        self.histograms: Dict[str, List[float]] = {}
        
    def increment_counter(self, name: str, value: int = 1, tags: Optional[Dict[str, str]] = None):
        """Increment counter"""
        key = self._make_key(name, tags)
        self.counters[key] = self.counters.get(key, 0) + value
        
    def set_gauge(self, name: str, value: float, tags: Optional[Dict[str, str]] = None):
        """Set gauge value"""
        key = self._make_key(name, tags)
        self.gauges[key] = value
        
    def record_histogram(self, name: str, value: float, tags: Optional[Dict[str, str]] = None):
        """Record histogram value"""
        key = self._make_key(name, tags)
        if key not in self.histograms:
            self.histograms[key] = []
        self.histograms[key].append(value)
        
    def get_counter(self, name: str, tags: Optional[Dict[str, str]] = None) -> int:
        """Get counter value"""
        key = self._make_key(name, tags)
        return self.counters.get(key, 0)
        
    def get_gauge(self, name: str, tags: Optional[Dict[str, str]] = None) -> float:
        """Get gauge value"""
        key = self._make_key(name, tags)
        return self.gauges.get(key, 0.0)
        
    def get_histogram_stats(self, name: str, tags: Optional[Dict[str, str]] = None) -> Dict[str, float]:
        """Get histogram statistics"""
        key = self._make_key(name, tags)
        values = self.histograms.get(key, [])
        
        if not values:
            return {"count": 0, "min": 0, "max": 0, "avg": 0}
            
        return {
            "count": len(values),
            "min": min(values),
            "max": max(values),
            "avg": sum(values) / len(values)
        }
        
    def _make_key(self, name: str, tags: Optional[Dict[str, str]]) -> str:
        """Make metric key with tags"""
        if not tags:
            return name
        tag_str = ",".join(f"{k}={v}" for k, v in sorted(tags.items()))
        return f"{name}[{tag_str}]"

class Logger:
    """Structured logger"""
    
    def __init__(self, name: str):
        self.name = name
        self.logger = logging.getLogger(name)
        
    def log(self, level: str, message: str, **kwargs):
        """Log with structured data"""
        log_data = {"message": message, **kwargs}
        log_message = f"{message} {kwargs}" if kwargs else message
        
        if level == "debug":
            self.logger.debug(log_message)
        elif level == "info":
            self.logger.info(log_message)
        elif level == "warning":
            self.logger.warning(log_message)
        elif level == "error":
            self.logger.error(log_message)
            
    def debug(self, message: str, **kwargs):
        """Debug log"""
        self.log("debug", message, **kwargs)
        
    def info(self, message: str, **kwargs):
        """Info log"""
        self.log("info", message, **kwargs)
        
    def warning(self, message: str, **kwargs):
        """Warning log"""
        self.log("warning", message, **kwargs)
        
    def error(self, message: str, **kwargs):
        """Error log"""
        self.log("error", message, **kwargs)

class HealthCheck:
    """Health check system"""
    
    def __init__(self):
        self.checks: Dict[str, bool] = {}
        
    def register_check(self, name: str, healthy: bool = True):
        """Register health check"""
        self.checks[name] = healthy
        
    def update_check(self, name: str, healthy: bool):
        """Update health check status"""
        self.checks[name] = healthy
        
    def is_healthy(self) -> bool:
        """Check if system is healthy"""
        return all(self.checks.values())
        
    def get_status(self) -> Dict[str, Any]:
        """Get health status"""
        return {
            "healthy": self.is_healthy(),
            "checks": self.checks
        }
