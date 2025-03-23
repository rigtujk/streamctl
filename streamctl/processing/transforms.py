"""
Data processing and transformation for streams
"""
import json
import logging
from typing import Any, Dict, List, Optional, Callable, Union
from dataclasses import dataclass
from enum import Enum
import re

logger = logging.getLogger(__name__)

class TransformType(Enum):
    """Types of transformations"""
    MAP = "map"
    FILTER = "filter"
    AGGREGATE = "aggregate"
    JOIN = "join"
    WINDOW = "window"
    FLATTEN = "flatten"
    ENRICH = "enrich"

@dataclass
class TransformStep:
    """Single transformation step"""
    type: TransformType
    config: Dict[str, Any]
    
    def apply(self, data: Any) -> Any:
        """Apply transformation"""
        if self.type == TransformType.MAP:
            return self._apply_map(data)
        elif self.type == TransformType.FILTER:
            return self._apply_filter(data)
        elif self.type == TransformType.FLATTEN:
            return self._apply_flatten(data)
        else:
            return data
            
    def _apply_map(self, data: Any) -> Any:
        """Apply mapping transformation"""
        field_mapping = self.config.get("fields", {})
        
        if isinstance(data, dict):
            result = {}
            for src, dst in field_mapping.items():
                if src in data:
                    result[dst] = data[src]
            return result
        return data
        
    def _apply_filter(self, data: Any) -> Optional[Any]:
        """Apply filter transformation"""
        condition = self.config.get("condition")
        
        if not condition:
            return data
            
        # Simple key=value filter
        if "=" in condition:
            key, value = condition.split("=", 1)
            if isinstance(data, dict) and str(data.get(key)) == value:
                return data
            return None
            
        return data
        
    def _apply_flatten(self, data: Any) -> Any:
        """Flatten nested structures"""
        if isinstance(data, dict):
            result = {}
            for key, value in data.items():
                if isinstance(value, dict):
                    for nested_key, nested_value in value.items():
                        result[f"{key}_{nested_key}"] = nested_value
                else:
                    result[key] = value
            return result
        return data

class Pipeline:
    """Data processing pipeline"""
    
    def __init__(self, name: str):
        self.name = name
        self.steps: List[TransformStep] = []
        
    def add_step(self, step: TransformStep):
        """Add transformation step"""
        self.steps.append(step)
        
    def process(self, data: Any) -> Optional[Any]:
        """Process data through pipeline"""
        result = data
        
        for step in self.steps:
            result = step.apply(result)
            if result is None:
                return None
                
        return result
        
    def process_batch(self, batch: List[Any]) -> List[Any]:
        """Process batch of data"""
        results = []
        
        for item in batch:
            result = self.process(item)
            if result is not None:
                results.append(result)
                
        return results

class DataEnricher:
    """Enriches data with additional information"""
    
    def __init__(self):
        self.enrichment_sources: Dict[str, Callable] = {}
        
    def register_source(self, name: str, source_func: Callable):
        """Register enrichment source"""
        self.enrichment_sources[name] = source_func
        
    def enrich(self, data: Dict[str, Any], sources: List[str]) -> Dict[str, Any]:
        """Enrich data with additional fields"""
        enriched = data.copy()
        
        for source_name in sources:
            if source_name in self.enrichment_sources:
                try:
                    additional_data = self.enrichment_sources[source_name](data)
                    enriched.update(additional_data)
                except Exception as e:
                    logger.error(f"Error enriching from {source_name}: {e}")
                    
        return enriched

class Aggregator:
    """Aggregates stream data"""
    
    def __init__(self, key_field: str, agg_functions: Dict[str, str]):
        self.key_field = key_field
        self.agg_functions = agg_functions
        self.state: Dict[str, Dict[str, Any]] = {}
        
    def aggregate(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Aggregate data point"""
        key = data.get(self.key_field)
        
        if key not in self.state:
            self.state[key] = {
                "count": 0,
                "sum": {},
                "min": {},
                "max": {},
                "values": {}
            }
            
        state = self.state[key]
        state["count"] += 1
        
        for field, func in self.agg_functions.items():
            value = data.get(field)
            
            if value is None:
                continue
                
            if func == "sum":
                state["sum"][field] = state["sum"].get(field, 0) + value
            elif func == "min":
                state["min"][field] = min(state["min"].get(field, float('inf')), value)
            elif func == "max":
                state["max"][field] = max(state["max"].get(field, float('-inf')), value)
            elif func == "avg":
                state["sum"][field] = state["sum"].get(field, 0) + value
                
        return self.get_result(key)
        
    def get_result(self, key: str) -> Dict[str, Any]:
        """Get aggregation result for key"""
        if key not in self.state:
            return {}
            
        state = self.state[key]
        result = {self.key_field: key, "count": state["count"]}
        
        for field, func in self.agg_functions.items():
            if func == "sum":
                result[f"{field}_sum"] = state["sum"].get(field, 0)
            elif func == "min":
                result[f"{field}_min"] = state["min"].get(field)
            elif func == "max":
                result[f"{field}_max"] = state["max"].get(field)
            elif func == "avg":
                total = state["sum"].get(field, 0)
                result[f"{field}_avg"] = total / state["count"] if state["count"] > 0 else 0
                
        return result
        
    def get_all_results(self) -> List[Dict[str, Any]]:
        """Get all aggregation results"""
        return [self.get_result(key) for key in self.state.keys()]

class WindowAggregator:
    """Time-based window aggregation"""
    
    def __init__(self, window_size_seconds: int, slide_interval_seconds: int):
        self.window_size = window_size_seconds
        self.slide_interval = slide_interval_seconds
        self.windows: List[Dict[str, Any]] = []
        
    def add_event(self, event: Dict[str, Any], timestamp: float):
        """Add event to windows"""
        import time
        
        # Create new window if needed
        current_time = timestamp or time.time()
        
        # Remove old windows
        cutoff = current_time - self.window_size
        self.windows = [w for w in self.windows if w["end_time"] > cutoff]
        
        # Add to active windows
        for window in self.windows:
            if window["start_time"] <= current_time <= window["end_time"]:
                window["events"].append(event)
                
        # Create new window if needed
        if not self.windows or current_time >= self.windows[-1]["end_time"]:
            new_window = {
                "start_time": current_time,
                "end_time": current_time + self.window_size,
                "events": [event]
            }
            self.windows.append(new_window)
            
    def get_window_results(self) -> List[Dict[str, Any]]:
        """Get results for all windows"""
        results = []
        
        for window in self.windows:
            result = {
                "start_time": window["start_time"],
                "end_time": window["end_time"],
                "event_count": len(window["events"]),
                "events": window["events"]
            }
            results.append(result)
            
        return results

class DataValidator:
    """Validates data against rules"""
    
    def __init__(self):
        self.rules: List[Dict[str, Any]] = []
        
    def add_rule(self, field: str, rule_type: str, value: Any):
        """Add validation rule"""
        self.rules.append({
            "field": field,
            "type": rule_type,
            "value": value
        })
        
    def validate(self, data: Dict[str, Any]) -> tuple:
        """Validate data against rules"""
        errors = []
        
        for rule in self.rules:
            field = rule["field"]
            rule_type = rule["type"]
            expected = rule["value"]
            
            if field not in data:
                if rule_type == "required":
                    errors.append(f"Missing required field: {field}")
                continue
                
            actual = data[field]
            
            if rule_type == "type":
                if not isinstance(actual, expected):
                    errors.append(f"Field {field} has wrong type")
            elif rule_type == "min":
                if actual < expected:
                    errors.append(f"Field {field} below minimum")
            elif rule_type == "max":
                if actual > expected:
                    errors.append(f"Field {field} above maximum")
            elif rule_type == "regex":
                if not re.match(expected, str(actual)):
                    errors.append(f"Field {field} does not match pattern")
            elif rule_type == "enum":
                if actual not in expected:
                    errors.append(f"Field {field} not in allowed values")
                    
        return len(errors) == 0, errors

class DataNormalizer:
    """Normalizes data to standard format"""
    
    def __init__(self):
        self.normalizers: Dict[str, Callable] = {}
        
    def register_normalizer(self, field: str, normalizer_func: Callable):
        """Register field normalizer"""
        self.normalizers[field] = normalizer_func
        
    def normalize(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize data"""
        normalized = data.copy()
        
        for field, normalizer in self.normalizers.items():
            if field in normalized:
                try:
                    normalized[field] = normalizer(normalized[field])
                except Exception as e:
                    logger.error(f"Error normalizing field {field}: {e}")
                    
        return normalized
        
    @staticmethod
    def lowercase_normalizer(value: str) -> str:
        """Normalize to lowercase"""
        return str(value).lower()
        
    @staticmethod
    def trim_normalizer(value: str) -> str:
        """Trim whitespace"""
        return str(value).strip()
        
    @staticmethod
    def number_normalizer(value: Any) -> float:
        """Normalize to number"""
        return float(value)

class DataDeduplicator:
    """Removes duplicate data"""
    
    def __init__(self, key_fields: List[str], window_seconds: int = 60):
        self.key_fields = key_fields
        self.window_seconds = window_seconds
        self.seen_keys: Dict[str, float] = {}
        
    def is_duplicate(self, data: Dict[str, Any]) -> bool:
        """Check if data is duplicate"""
        import time
        
        # Generate key from fields
        key_parts = [str(data.get(field, "")) for field in self.key_fields]
        key = "|".join(key_parts)
        
        current_time = time.time()
        
        # Clean old entries
        cutoff = current_time - self.window_seconds
        self.seen_keys = {k: v for k, v in self.seen_keys.items() if v > cutoff}
        
        # Check if seen
        if key in self.seen_keys:
            return True
            
        self.seen_keys[key] = current_time
        return False

class DataSampler:
    """Samples data from stream"""
    
    def __init__(self, sample_rate: float):
        self.sample_rate = sample_rate
        self.count = 0
        
    def should_sample(self) -> bool:
        """Determine if current item should be sampled"""
        import random
        self.count += 1
        return random.random() < self.sample_rate

class DataPartitioner:
    """Partitions data for parallel processing"""
    
    def __init__(self, partition_count: int, partition_key: str):
        self.partition_count = partition_count
        self.partition_key = partition_key
        
    def get_partition(self, data: Dict[str, Any]) -> int:
        """Get partition number for data"""
        key = data.get(self.partition_key, "")
        hash_value = hash(str(key))
        return hash_value % self.partition_count

class DataJoiner:
    """Joins data from multiple streams"""
    
    def __init__(self, join_key: str, window_seconds: int = 60):
        self.join_key = join_key
        self.window_seconds = window_seconds
        self.left_buffer: Dict[str, List[Dict[str, Any]]] = {}
        self.right_buffer: Dict[str, List[Dict[str, Any]]] = {}
        
    def add_left(self, data: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Add data to left side and return matches"""
        key = data.get(self.join_key)
        
        if key not in self.left_buffer:
            self.left_buffer[key] = []
        self.left_buffer[key].append(data)
        
        return self._find_matches(key)
        
    def add_right(self, data: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Add data to right side and return matches"""
        key = data.get(self.join_key)
        
        if key not in self.right_buffer:
            self.right_buffer[key] = []
        self.right_buffer[key].append(data)
        
        return self._find_matches(key)
        
    def _find_matches(self, key: str) -> List[Dict[str, Any]]:
        """Find matching records"""
        matches = []
        
        left_records = self.left_buffer.get(key, [])
        right_records = self.right_buffer.get(key, [])
        
        for left in left_records:
            for right in right_records:
                joined = {**left, **right}
                matches.append(joined)
                
        return matches

class DataSerializer:
    """Serializes data to various formats"""
    
    @staticmethod
    def to_json(data: Any) -> str:
        """Serialize to JSON"""
        return json.dumps(data)
        
    @staticmethod
    def from_json(data: str) -> Any:
        """Deserialize from JSON"""
        return json.loads(data)
        
    @staticmethod
    def to_csv_row(data: Dict[str, Any], fields: List[str]) -> str:
        """Serialize to CSV row"""
        values = [str(data.get(field, "")) for field in fields]
        return ",".join(values)
        
    @staticmethod
    def from_csv_row(row: str, fields: List[str]) -> Dict[str, Any]:
        """Deserialize from CSV row"""
        values = row.split(",")
        return {field: value for field, value in zip(fields, values)}
