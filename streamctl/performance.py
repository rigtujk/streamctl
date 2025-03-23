"""
Performance optimization utilities
"""
import time
import logging
from typing import Any, Callable, Dict, List
from collections import deque

logger = logging.getLogger(__name__)

class BatchOptimizer:
    """Optimize batch sizes dynamically"""
    
    def __init__(self, initial_size: int = 100):
        self.current_size = initial_size
        self.min_size = 10
        self.max_size = 10000
        self.performance_history = deque(maxlen=100)
        
    def adjust_batch_size(self, throughput: float, latency: float):
        """Adjust batch size based on performance"""
        if latency > 100:
            self.current_size = max(self.min_size, int(self.current_size * 0.8))
        elif latency < 10 and throughput < 1000:
            self.current_size = min(self.max_size, int(self.current_size * 1.2))
            
        self.performance_history.append({
            "batch_size": self.current_size,
            "throughput": throughput,
            "latency": latency,
            "timestamp": time.time()
        })
        
    def get_optimal_size(self) -> int:
        """Get current optimal batch size"""
        return self.current_size

class ConnectionPool:
    """Connection pooling for stream clients"""
    
    def __init__(self, max_connections: int = 10):
        self.max_connections = max_connections
        self.connections = []
        self.available = []
        self.in_use = []
        
    def acquire(self):
        """Acquire connection from pool"""
        if self.available:
            conn = self.available.pop()
            self.in_use.append(conn)
            return conn
        elif len(self.connections) < self.max_connections:
            conn = self._create_connection()
            self.connections.append(conn)
            self.in_use.append(conn)
            return conn
        else:
            raise Exception("No connections available")
            
    def release(self, conn):
        """Release connection back to pool"""
        if conn in self.in_use:
            self.in_use.remove(conn)
            self.available.append(conn)
            
    def _create_connection(self):
        """Create new connection"""
        return {"id": len(self.connections)}

class MemoryOptimizer:
    """Optimize memory usage"""
    
    def __init__(self):
        self.buffer_sizes = {}
        
    def optimize_buffer(self, name: str, current_size: int, usage: float):
        """Optimize buffer size"""
        if usage > 0.9:
            new_size = int(current_size * 1.5)
        elif usage < 0.3:
            new_size = int(current_size * 0.7)
        else:
            new_size = current_size
            
        self.buffer_sizes[name] = new_size
        return new_size

class CompressionHelper:
    """Data compression utilities"""
    
    @staticmethod
    def compress(data: bytes) -> bytes:
        """Compress data"""
        import zlib
        return zlib.compress(data)
        
    @staticmethod
    def decompress(data: bytes) -> bytes:
        """Decompress data"""
        import zlib
        return zlib.decompress(data)

class CacheOptimizer:
    """Optimize caching strategy"""
    
    def __init__(self):
        self.hit_rates = {}
        
    def record_access(self, key: str, hit: bool):
        """Record cache access"""
        if key not in self.hit_rates:
            self.hit_rates[key] = {"hits": 0, "misses": 0}
            
        if hit:
            self.hit_rates[key]["hits"] += 1
        else:
            self.hit_rates[key]["misses"] += 1
            
    def should_cache(self, key: str) -> bool:
        """Determine if key should be cached"""
        if key not in self.hit_rates:
            return True
            
        stats = self.hit_rates[key]
        total = stats["hits"] + stats["misses"]
        
        if total < 10:
            return True
            
        hit_rate = stats["hits"] / total
        return hit_rate > 0.5
