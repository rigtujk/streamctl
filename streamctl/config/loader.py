"""
Configuration management for streamctl
"""
import os
import json
import yaml
import logging
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, asdict
from pathlib import Path

logger = logging.getLogger(__name__)

@dataclass
class StreamConfig:
    """Configuration for a stream"""
    name: str
    protocol: str
    host: str
    port: int
    resource: str
    username: Optional[str] = None
    password: Optional[str] = None
    ssl: bool = False
    consumer_group: Optional[str] = None
    batch_size: int = 100
    max_retries: int = 3
    timeout: int = 30
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
        
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'StreamConfig':
        return cls(**data)

@dataclass
class TransformConfig:
    """Configuration for stream transformation"""
    name: str
    input_stream: str
    output_stream: str
    filter_expression: Optional[str] = None
    transform_function: Optional[str] = None
    batch_size: int = 100
    enable_dlq: bool = True
    dlq_stream: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
        
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'TransformConfig':
        return cls(**data)

@dataclass
class MonitoringConfig:
    """Configuration for monitoring"""
    enabled: bool = True
    interval_seconds: int = 5
    retention_seconds: int = 3600
    metrics: List[str] = None
    alert_rules: List[Dict[str, Any]] = None
    
    def __post_init__(self):
        if self.metrics is None:
            self.metrics = [
                "messages_per_second",
                "bytes_per_second",
                "error_rate",
                "lag"
            ]
        if self.alert_rules is None:
            self.alert_rules = []
            
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
        
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'MonitoringConfig':
        return cls(**data)

@dataclass
class ApplicationConfig:
    """Main application configuration"""
    streams: Dict[str, StreamConfig]
    transforms: Dict[str, TransformConfig]
    monitoring: MonitoringConfig
    log_level: str = "INFO"
    max_workers: int = 4
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "streams": {k: v.to_dict() for k, v in self.streams.items()},
            "transforms": {k: v.to_dict() for k, v in self.transforms.items()},
            "monitoring": self.monitoring.to_dict(),
            "log_level": self.log_level,
            "max_workers": self.max_workers
        }
        
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ApplicationConfig':
        streams = {k: StreamConfig.from_dict(v) for k, v in data.get("streams", {}).items()}
        transforms = {k: TransformConfig.from_dict(v) for k, v in data.get("transforms", {}).items()}
        monitoring = MonitoringConfig.from_dict(data.get("monitoring", {}))
        
        return cls(
            streams=streams,
            transforms=transforms,
            monitoring=monitoring,
            log_level=data.get("log_level", "INFO"),
            max_workers=data.get("max_workers", 4)
        )

class ConfigLoader:
    """Loads configuration from various sources"""
    
    def __init__(self, config_path: Optional[str] = None):
        self.config_path = config_path or self._find_config_file()
        self.config: Optional[ApplicationConfig] = None
        
    def _find_config_file(self) -> Optional[str]:
        """Find configuration file in standard locations"""
        search_paths = [
            "streamctl.yaml",
            "streamctl.yml",
            "streamctl.json",
            os.path.expanduser("~/.streamctl/config.yaml"),
            os.path.expanduser("~/.streamctl/config.yml"),
            "/etc/streamctl/config.yaml"
        ]
        
        for path in search_paths:
            if os.path.exists(path):
                logger.info(f"Found config file: {path}")
                return path
                
        return None
        
    def load(self) -> ApplicationConfig:
        """Load configuration from file"""
        if not self.config_path:
            logger.warning("No config file found, using defaults")
            return self._default_config()
            
        logger.info(f"Loading config from {self.config_path}")
        
        with open(self.config_path, 'r') as f:
            if self.config_path.endswith('.json'):
                data = json.load(f)
            else:
                data = yaml.safe_load(f)
                
        self.config = ApplicationConfig.from_dict(data)
        return self.config
        
    def save(self, config: ApplicationConfig, path: Optional[str] = None):
        """Save configuration to file"""
        save_path = path or self.config_path
        
        if not save_path:
            raise ValueError("No config path specified")
            
        logger.info(f"Saving config to {save_path}")
        
        data = config.to_dict()
        
        with open(save_path, 'w') as f:
            if save_path.endswith('.json'):
                json.dump(data, f, indent=2)
            else:
                yaml.dump(data, f, default_flow_style=False)
                
    def _default_config(self) -> ApplicationConfig:
        """Create default configuration"""
        return ApplicationConfig(
            streams={},
            transforms={},
            monitoring=MonitoringConfig()
        )
        
    def get_stream(self, name: str) -> Optional[StreamConfig]:
        """Get stream configuration by name"""
        if not self.config:
            self.load()
        return self.config.streams.get(name)
        
    def get_transform(self, name: str) -> Optional[TransformConfig]:
        """Get transform configuration by name"""
        if not self.config:
            self.load()
        return self.config.transforms.get(name)

class EnvironmentConfigLoader:
    """Loads configuration from environment variables"""
    
    PREFIX = "STREAMCTL_"
    
    @classmethod
    def load_stream_config(cls, name: str) -> Optional[StreamConfig]:
        """Load stream config from environment variables"""
        prefix = f"{cls.PREFIX}{name.upper()}_"
        
        protocol = os.getenv(f"{prefix}PROTOCOL")
        if not protocol:
            return None
            
        return StreamConfig(
            name=name,
            protocol=protocol,
            host=os.getenv(f"{prefix}HOST", "localhost"),
            port=int(os.getenv(f"{prefix}PORT", "0")),
            resource=os.getenv(f"{prefix}RESOURCE", ""),
            username=os.getenv(f"{prefix}USERNAME"),
            password=os.getenv(f"{prefix}PASSWORD"),
            ssl=os.getenv(f"{prefix}SSL", "false").lower() == "true",
            consumer_group=os.getenv(f"{prefix}CONSUMER_GROUP")
        )
        
    @classmethod
    def load_monitoring_config(cls) -> MonitoringConfig:
        """Load monitoring config from environment variables"""
        return MonitoringConfig(
            enabled=os.getenv(f"{cls.PREFIX}MONITORING_ENABLED", "true").lower() == "true",
            interval_seconds=int(os.getenv(f"{cls.PREFIX}MONITORING_INTERVAL", "5")),
            retention_seconds=int(os.getenv(f"{cls.PREFIX}MONITORING_RETENTION", "3600"))
        )

class ConfigValidator:
    """Validates configuration"""
    
    @staticmethod
    def validate_stream_config(config: StreamConfig) -> List[str]:
        """Validate stream configuration"""
        errors = []
        
        if not config.name:
            errors.append("Stream name is required")
            
        if not config.protocol:
            errors.append("Protocol is required")
            
        if not config.host:
            errors.append("Host is required")
            
        if config.port <= 0:
            errors.append("Port must be positive")
            
        if config.batch_size <= 0:
            errors.append("Batch size must be positive")
            
        if config.max_retries < 0:
            errors.append("Max retries cannot be negative")
            
        if config.timeout <= 0:
            errors.append("Timeout must be positive")
            
        return errors
        
    @staticmethod
    def validate_transform_config(config: TransformConfig) -> List[str]:
        """Validate transform configuration"""
        errors = []
        
        if not config.name:
            errors.append("Transform name is required")
            
        if not config.input_stream:
            errors.append("Input stream is required")
            
        if not config.output_stream:
            errors.append("Output stream is required")
            
        if config.batch_size <= 0:
            errors.append("Batch size must be positive")
            
        if config.enable_dlq and not config.dlq_stream:
            errors.append("DLQ stream is required when DLQ is enabled")
            
        return errors
        
    @staticmethod
    def validate_application_config(config: ApplicationConfig) -> List[str]:
        """Validate application configuration"""
        errors = []
        
        if config.max_workers <= 0:
            errors.append("Max workers must be positive")
            
        if config.log_level not in ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]:
            errors.append(f"Invalid log level: {config.log_level}")
            
        for name, stream in config.streams.items():
            stream_errors = ConfigValidator.validate_stream_config(stream)
            errors.extend([f"Stream {name}: {e}" for e in stream_errors])
            
        for name, transform in config.transforms.items():
            transform_errors = ConfigValidator.validate_transform_config(transform)
            errors.extend([f"Transform {name}: {e}" for e in transform_errors])
            
        return errors
