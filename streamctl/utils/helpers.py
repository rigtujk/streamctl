"""
Utility functions for streamctl
"""
import time
import hashlib
import logging
from typing import Any, Dict, List, Optional, Callable
from functools import wraps
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)

def retry_with_backoff(max_retries: int = 3, initial_delay: float = 1.0, 
                       backoff_factor: float = 2.0, max_delay: float = 60.0):
    """Decorator for retrying functions with exponential backoff"""
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            delay = initial_delay
            last_exception = None
            
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    if attempt < max_retries - 1:
                        logger.warning(f"Attempt {attempt + 1} failed: {e}, retrying in {delay}s")
                        time.sleep(delay)
                        delay = min(delay * backoff_factor, max_delay)
                    else:
                        logger.error(f"All {max_retries} attempts failed")
                        
            raise last_exception
            
        return wrapper
    return decorator

def rate_limit(calls_per_second: float):
    """Decorator for rate limiting function calls"""
    min_interval = 1.0 / calls_per_second
    last_call = [0.0]
    
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            elapsed = time.time() - last_call[0]
            if elapsed < min_interval:
                time.sleep(min_interval - elapsed)
            last_call[0] = time.time()
            return func(*args, **kwargs)
        return wrapper
    return decorator

def timed(func: Callable) -> Callable:
    """Decorator to measure function execution time"""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start = time.time()
        result = func(*args, **kwargs)
        duration = time.time() - start
        logger.debug(f"{func.__name__} took {duration:.3f}s")
        return result
    return wrapper

def memoize(ttl_seconds: Optional[int] = None):
    """Decorator for memoizing function results with optional TTL"""
    def decorator(func: Callable) -> Callable:
        cache = {}
        cache_times = {}
        
        @wraps(func)
        def wrapper(*args, **kwargs):
            key = str(args) + str(kwargs)
            
            if key in cache:
                if ttl_seconds is None:
                    return cache[key]
                    
                if time.time() - cache_times[key] < ttl_seconds:
                    return cache[key]
                else:
                    del cache[key]
                    del cache_times[key]
                    
            result = func(*args, **kwargs)
            cache[key] = result
            cache_times[key] = time.time()
            return result
            
        return wrapper
    return decorator

class CircuitBreaker:
    """Circuit breaker pattern implementation"""
    
    def __init__(self, failure_threshold: int = 5, timeout_seconds: int = 60):
        self.failure_threshold = failure_threshold
        self.timeout_seconds = timeout_seconds
        self.failure_count = 0
        self.last_failure_time = None
        self.state = "closed"  # closed, open, half_open
        
    def call(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with circuit breaker protection"""
        if self.state == "open":
            if time.time() - self.last_failure_time >= self.timeout_seconds:
                self.state = "half_open"
                logger.info("Circuit breaker entering half-open state")
            else:
                raise Exception("Circuit breaker is open")
                
        try:
            result = func(*args, **kwargs)
            
            if self.state == "half_open":
                self.state = "closed"
                self.failure_count = 0
                logger.info("Circuit breaker closed")
                
            return result
            
        except Exception as e:
            self.failure_count += 1
            self.last_failure_time = time.time()
            
            if self.failure_count >= self.failure_threshold:
                self.state = "open"
                logger.warning("Circuit breaker opened")
                
            raise e

class BatchProcessor:
    """Utility for processing items in batches"""
    
    def __init__(self, batch_size: int = 100, flush_interval: float = 5.0):
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.batch = []
        self.last_flush = time.time()
        
    def add(self, item: Any, process_func: Callable[[List[Any]], None]):
        """Add item to batch and process if needed"""
        self.batch.append(item)
        
        if len(self.batch) >= self.batch_size:
            self.flush(process_func)
        elif time.time() - self.last_flush >= self.flush_interval:
            self.flush(process_func)
            
    def flush(self, process_func: Callable[[List[Any]], None]):
        """Flush current batch"""
        if self.batch:
            process_func(self.batch)
            self.batch = []
            self.last_flush = time.time()

class RateLimiter:
    """Token bucket rate limiter"""
    
    def __init__(self, rate: float, capacity: int):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity
        self.last_update = time.time()
        
    def acquire(self, tokens: int = 1) -> bool:
        """Try to acquire tokens"""
        self._refill()
        
        if self.tokens >= tokens:
            self.tokens -= tokens
            return True
        return False
        
    def _refill(self):
        """Refill tokens based on elapsed time"""
        now = time.time()
        elapsed = now - self.last_update
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        self.last_update = now

def format_bytes(bytes_count: int) -> str:
    """Format bytes as human readable string"""
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if bytes_count < 1024.0:
            return f"{bytes_count:.2f} {unit}"
        bytes_count /= 1024.0
    return f"{bytes_count:.2f} PB"

def format_duration(seconds: float) -> str:
    """Format duration as human readable string"""
    if seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        return f"{seconds/60:.1f}m"
    elif seconds < 86400:
        return f"{seconds/3600:.1f}h"
    else:
        return f"{seconds/86400:.1f}d"

def parse_connection_string(conn_str: str) -> Dict[str, Any]:
    """Parse connection string into components"""
    if "://" not in conn_str:
        raise ValueError(f"Invalid connection string: {conn_str}")
        
    protocol, rest = conn_str.split("://", 1)
    
    auth = None
    if "@" in rest:
        auth, rest = rest.split("@", 1)
        
    if "/" in rest:
        host_port, resource = rest.split("/", 1)
    else:
        host_port = rest
        resource = ""
        
    if ":" in host_port:
        host, port = host_port.rsplit(":", 1)
        port = int(port)
    else:
        host = host_port
        port = None
        
    result = {
        "protocol": protocol,
        "host": host,
        "port": port,
        "resource": resource
    }
    
    if auth:
        if ":" in auth:
            username, password = auth.split(":", 1)
            result["username"] = username
            result["password"] = password
        else:
            result["username"] = auth
            
    return result

def generate_id(prefix: str = "") -> str:
    """Generate unique ID"""
    import uuid
    unique_id = str(uuid.uuid4())
    return f"{prefix}{unique_id}" if prefix else unique_id

def hash_message(message: Any) -> str:
    """Generate hash of message"""
    message_str = str(message)
    return hashlib.sha256(message_str.encode()).hexdigest()

class TimeWindow:
    """Sliding time window for tracking events"""
    
    def __init__(self, window_seconds: int):
        self.window_seconds = window_seconds
        self.events = []
        
    def add_event(self, timestamp: Optional[float] = None):
        """Add event to window"""
        if timestamp is None:
            timestamp = time.time()
        self.events.append(timestamp)
        self._cleanup()
        
    def get_count(self) -> int:
        """Get count of events in current window"""
        self._cleanup()
        return len(self.events)
        
    def get_rate(self) -> float:
        """Get rate of events per second"""
        count = self.get_count()
        return count / self.window_seconds if self.window_seconds > 0 else 0.0
        
    def _cleanup(self):
        """Remove events outside window"""
        cutoff = time.time() - self.window_seconds
        self.events = [e for e in self.events if e >= cutoff]
