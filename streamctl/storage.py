"""
Storage and persistence for stream data
"""
import os
import json
import logging
import sqlite3
from typing import Any, Dict, List, Optional, Iterator
from dataclasses import dataclass, asdict
from datetime import datetime
import time

logger = logging.getLogger(__name__)

@dataclass
class StorageConfig:
    """Configuration for storage backend"""
    backend_type: str  # sqlite, file, memory
    path: Optional[str] = None
    max_size_mb: int = 1000
    retention_days: int = 7
    compression: bool = False

class StorageBackend:
    """Abstract storage backend"""
    
    def write(self, key: str, data: Any):
        """Write data to storage"""
        raise NotImplementedError
        
    def read(self, key: str) -> Optional[Any]:
        """Read data from storage"""
        raise NotImplementedError
        
    def delete(self, key: str):
        """Delete data from storage"""
        raise NotImplementedError
        
    def list_keys(self, prefix: Optional[str] = None) -> List[str]:
        """List all keys"""
        raise NotImplementedError
        
    def close(self):
        """Close storage backend"""
        pass

class MemoryStorage(StorageBackend):
    """In-memory storage backend"""
    
    def __init__(self):
        self.data: Dict[str, Any] = {}
        
    def write(self, key: str, data: Any):
        """Write to memory"""
        self.data[key] = data
        
    def read(self, key: str) -> Optional[Any]:
        """Read from memory"""
        return self.data.get(key)
        
    def delete(self, key: str):
        """Delete from memory"""
        if key in self.data:
            del self.data[key]
            
    def list_keys(self, prefix: Optional[str] = None) -> List[str]:
        """List keys"""
        if prefix:
            return [k for k in self.data.keys() if k.startswith(prefix)]
        return list(self.data.keys())
        
    def clear(self):
        """Clear all data"""
        self.data.clear()

class FileStorage(StorageBackend):
    """File-based storage backend"""
    
    def __init__(self, base_path: str):
        self.base_path = base_path
        os.makedirs(base_path, exist_ok=True)
        
    def _get_file_path(self, key: str) -> str:
        """Get file path for key"""
        safe_key = key.replace("/", "_").replace("\\", "_")
        return os.path.join(self.base_path, f"{safe_key}.json")
        
    def write(self, key: str, data: Any):
        """Write to file"""
        file_path = self._get_file_path(key)
        
        with open(file_path, 'w') as f:
            json.dump(data, f)
            
    def read(self, key: str) -> Optional[Any]:
        """Read from file"""
        file_path = self._get_file_path(key)
        
        if not os.path.exists(file_path):
            return None
            
        with open(file_path, 'r') as f:
            return json.load(f)
            
    def delete(self, key: str):
        """Delete file"""
        file_path = self._get_file_path(key)
        
        if os.path.exists(file_path):
            os.remove(file_path)
            
    def list_keys(self, prefix: Optional[str] = None) -> List[str]:
        """List keys"""
        keys = []
        
        for filename in os.listdir(self.base_path):
            if filename.endswith('.json'):
                key = filename[:-5]
                if prefix is None or key.startswith(prefix):
                    keys.append(key)
                    
        return keys

class SQLiteStorage(StorageBackend):
    """SQLite-based storage backend"""
    
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self._init_schema()
        
    def _init_schema(self):
        """Initialize database schema"""
        cursor = self.conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS storage (
                key TEXT PRIMARY KEY,
                data TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_created_at ON storage(created_at)
        """)
        self.conn.commit()
        
    def write(self, key: str, data: Any):
        """Write to database"""
        cursor = self.conn.cursor()
        data_json = json.dumps(data)
        now = time.time()
        
        cursor.execute("""
            INSERT OR REPLACE INTO storage (key, data, created_at, updated_at)
            VALUES (?, ?, ?, ?)
        """, (key, data_json, now, now))
        
        self.conn.commit()
        
    def read(self, key: str) -> Optional[Any]:
        """Read from database"""
        cursor = self.conn.cursor()
        cursor.execute('SELECT data FROM storage WHERE key = ?', (key,))
        
        row = cursor.fetchone()
        if row:
            return json.loads(row[0])
        return None
        
    def delete(self, key: str):
        """Delete from database"""
        cursor = self.conn.cursor()
        cursor.execute('DELETE FROM storage WHERE key = ?', (key,))
        self.conn.commit()
        
    def list_keys(self, prefix: Optional[str] = None) -> List[str]:
        """List keys"""
        cursor = self.conn.cursor()
        
        if prefix:
            cursor.execute('SELECT key FROM storage WHERE key LIKE ?', (f'{prefix}%',))
        else:
            cursor.execute('SELECT key FROM storage')
            
        return [row[0] for row in cursor.fetchall()]
        
    def cleanup_old_records(self, retention_days: int):
        """Delete old records"""
        cutoff = time.time() - (retention_days * 86400)
        cursor = self.conn.cursor()
        cursor.execute('DELETE FROM storage WHERE created_at < ?', (cutoff,))
        deleted = cursor.rowcount
        self.conn.commit()
        logger.info(f"Cleaned up {deleted} old records")
        
    def close(self):
        """Close database connection"""
        self.conn.close()

class MessageStore:
    """Stores stream messages"""
    
    def __init__(self, storage: StorageBackend):
        self.storage = storage
        
    def store_message(self, stream: str, message_id: str, message: Dict[str, Any]):
        """Store a message"""
        key = f"message:{stream}:{message_id}"
        data = {
            "message_id": message_id,
            "stream": stream,
            "message": message,
            "timestamp": time.time()
        }
        self.storage.write(key, data)
        
    def get_message(self, stream: str, message_id: str) -> Optional[Dict[str, Any]]:
        """Get a message"""
        key = f"message:{stream}:{message_id}"
        return self.storage.read(key)
        
    def list_messages(self, stream: str) -> List[Dict[str, Any]]:
        """List all messages for stream"""
        prefix = f"message:{stream}:"
        keys = self.storage.list_keys(prefix)
        
        messages = []
        for key in keys:
            data = self.storage.read(key)
            if data:
                messages.append(data)
                
        return messages

class StateStore:
    """Stores processing state"""
    
    def __init__(self, storage: StorageBackend):
        self.storage = storage
        
    def save_state(self, processor_id: str, state: Dict[str, Any]):
        """Save processor state"""
        key = f"state:{processor_id}"
        data = {
            "processor_id": processor_id,
            "state": state,
            "timestamp": time.time()
        }
        self.storage.write(key, data)
        
    def load_state(self, processor_id: str) -> Optional[Dict[str, Any]]:
        """Load processor state"""
        key = f"state:{processor_id}"
        data = self.storage.read(key)
        
        if data:
            return data.get("state")
        return None
        
    def delete_state(self, processor_id: str):
        """Delete processor state"""
        key = f"state:{processor_id}"
        self.storage.delete(key)

class CheckpointManager:
    """Manages processing checkpoints"""
    
    def __init__(self, storage: StorageBackend):
        self.storage = storage
        
    def save_checkpoint(self, stream: str, consumer_group: str, 
                       partition: int, offset: int):
        """Save checkpoint"""
        key = f"checkpoint:{stream}:{consumer_group}:{partition}"
        data = {
            "stream": stream,
            "consumer_group": consumer_group,
            "partition": partition,
            "offset": offset,
            "timestamp": time.time()
        }
        self.storage.write(key, data)
        
    def load_checkpoint(self, stream: str, consumer_group: str, 
                       partition: int) -> Optional[int]:
        """Load checkpoint"""
        key = f"checkpoint:{stream}:{consumer_group}:{partition}"
        data = self.storage.read(key)
        
        if data:
            return data.get("offset")
        return None
        
    def list_checkpoints(self, stream: str, consumer_group: str) -> Dict[int, int]:
        """List all checkpoints for consumer group"""
        prefix = f"checkpoint:{stream}:{consumer_group}:"
        keys = self.storage.list_keys(prefix)
        
        checkpoints = {}
        for key in keys:
            data = self.storage.read(key)
            if data:
                checkpoints[data["partition"]] = data["offset"]
                
        return checkpoints

class MetricsStore:
    """Stores metrics data"""
    
    def __init__(self, storage: StorageBackend):
        self.storage = storage
        
    def store_metric(self, metric_name: str, value: float, 
                    tags: Optional[Dict[str, str]] = None):
        """Store metric value"""
        timestamp = time.time()
        key = f"metric:{metric_name}:{int(timestamp)}"
        
        data = {
            "metric_name": metric_name,
            "value": value,
            "timestamp": timestamp,
            "tags": tags or {}
        }
        
        self.storage.write(key, data)
        
    def get_metrics(self, metric_name: str, start_time: float, 
                   end_time: float) -> List[Dict[str, Any]]:
        """Get metrics in time range"""
        prefix = f"metric:{metric_name}:"
        keys = self.storage.list_keys(prefix)
        
        metrics = []
        for key in keys:
            data = self.storage.read(key)
            if data and start_time <= data["timestamp"] <= end_time:
                metrics.append(data)
                
        return sorted(metrics, key=lambda x: x["timestamp"])

class CacheManager:
    """Manages cached data"""
    
    def __init__(self, storage: StorageBackend, ttl_seconds: int = 300):
        self.storage = storage
        self.ttl_seconds = ttl_seconds
        
    def set(self, key: str, value: Any, ttl: Optional[int] = None):
        """Set cached value"""
        cache_key = f"cache:{key}"
        expiry = time.time() + (ttl or self.ttl_seconds)
        
        data = {
            "value": value,
            "expiry": expiry
        }
        
        self.storage.write(cache_key, data)
        
    def get(self, key: str) -> Optional[Any]:
        """Get cached value"""
        cache_key = f"cache:{key}"
        data = self.storage.read(cache_key)
        
        if not data:
            return None
            
        if time.time() > data["expiry"]:
            self.storage.delete(cache_key)
            return None
            
        return data["value"]
        
    def delete(self, key: str):
        """Delete cached value"""
        cache_key = f"cache:{key}"
        self.storage.delete(cache_key)
        
    def clear_expired(self):
        """Clear all expired cache entries"""
        prefix = "cache:"
        keys = self.storage.list_keys(prefix)
        
        now = time.time()
        cleared = 0
        
        for key in keys:
            data = self.storage.read(key)
            if data and now > data["expiry"]:
                self.storage.delete(key)
                cleared += 1
                
        logger.info(f"Cleared {cleared} expired cache entries")

class StorageFactory:
    """Factory for creating storage backends"""
    
    @staticmethod
    def create(config: StorageConfig) -> StorageBackend:
        """Create storage backend from config"""
        if config.backend_type == "memory":
            return MemoryStorage()
        elif config.backend_type == "file":
            if not config.path:
                raise ValueError("File storage requires path")
            return FileStorage(config.path)
        elif config.backend_type == "sqlite":
            if not config.path:
                raise ValueError("SQLite storage requires path")
            return SQLiteStorage(config.path)
        else:
            raise ValueError(f"Unknown storage backend: {config.backend_type}")
