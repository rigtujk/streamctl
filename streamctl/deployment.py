"""
Deployment and operations utilities
"""
import os
import json
import logging
from typing import Any, Dict, List, Optional
import subprocess
import time

logger = logging.getLogger(__name__)

class DeploymentConfig:
    """Deployment configuration"""
    
    def __init__(self):
        self.environment = "production"
        self.replicas = 3
        self.resources = {
            "cpu": "1000m",
            "memory": "2Gi"
        }
        self.env_vars = {}
        
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return {
            "environment": self.environment,
            "replicas": self.replicas,
            "resources": self.resources,
            "env_vars": self.env_vars
        }

class KubernetesDeployer:
    """Deploy to Kubernetes"""
    
    def __init__(self, namespace: str = "default"):
        self.namespace = namespace
        
    def deploy(self, config: DeploymentConfig):
        """Deploy application"""
        logger.info(f"Deploying to Kubernetes namespace {self.namespace}")
        
        manifest = self._generate_manifest(config)
        self._apply_manifest(manifest)
        
    def _generate_manifest(self, config: DeploymentConfig) -> Dict[str, Any]:
        """Generate Kubernetes manifest"""
        return {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "streamctl",
                "namespace": self.namespace
            },
            "spec": {
                "replicas": config.replicas,
                "selector": {
                    "matchLabels": {
                        "app": "streamctl"
                    }
                },
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "streamctl"
                        }
                    },
                    "spec": {
                        "containers": [{
                            "name": "streamctl",
                            "image": "streamctl:latest",
                            "resources": {
                                "requests": config.resources,
                                "limits": config.resources
                            },
                            "env": [
                                {"name": k, "value": v}
                                for k, v in config.env_vars.items()
                            ]
                        }]
                    }
                }
            }
        }
        
    def _apply_manifest(self, manifest: Dict[str, Any]):
        """Apply Kubernetes manifest"""
        logger.info("Applying Kubernetes manifest")
        
    def scale(self, replicas: int):
        """Scale deployment"""
        logger.info(f"Scaling to {replicas} replicas")
        
    def rollback(self):
        """Rollback deployment"""
        logger.info("Rolling back deployment")

class DockerBuilder:
    """Build Docker images"""
    
    def __init__(self, dockerfile_path: str = "Dockerfile"):
        self.dockerfile_path = dockerfile_path
        
    def build(self, tag: str, build_args: Optional[Dict[str, str]] = None):
        """Build Docker image"""
        logger.info(f"Building Docker image: {tag}")
        
        cmd = ["docker", "build", "-t", tag, "-f", self.dockerfile_path, "."]
        
        if build_args:
            for key, value in build_args.items():
                cmd.extend(["--build-arg", f"{key}={value}"])
                
        logger.info(f"Running: {' '.join(cmd)}")
        
    def push(self, tag: str):
        """Push Docker image"""
        logger.info(f"Pushing Docker image: {tag}")
        
    def tag_image(self, source: str, target: str):
        """Tag Docker image"""
        logger.info(f"Tagging {source} as {target}")

class ConfigManager:
    """Manage configuration across environments"""
    
    def __init__(self):
        self.configs: Dict[str, Dict[str, Any]] = {}
        
    def load_config(self, environment: str, path: str):
        """Load configuration for environment"""
        logger.info(f"Loading config for {environment} from {path}")
        
        with open(path, 'r') as f:
            self.configs[environment] = json.load(f)
            
    def get_config(self, environment: str) -> Dict[str, Any]:
        """Get configuration for environment"""
        return self.configs.get(environment, {})
        
    def set_config(self, environment: str, key: str, value: Any):
        """Set configuration value"""
        if environment not in self.configs:
            self.configs[environment] = {}
        self.configs[environment][key] = value
        
    def save_config(self, environment: str, path: str):
        """Save configuration to file"""
        logger.info(f"Saving config for {environment} to {path}")
        
        with open(path, 'w') as f:
            json.dump(self.configs[environment], f, indent=2)

class SecretManager:
    """Manage secrets securely"""
    
    def __init__(self):
        self.secrets: Dict[str, str] = {}
        
    def set_secret(self, key: str, value: str):
        """Set secret value"""
        self.secrets[key] = value
        logger.info(f"Set secret: {key}")
        
    def get_secret(self, key: str) -> Optional[str]:
        """Get secret value"""
        return self.secrets.get(key)
        
    def delete_secret(self, key: str):
        """Delete secret"""
        if key in self.secrets:
            del self.secrets[key]
            logger.info(f"Deleted secret: {key}")
            
    def load_from_env(self, prefix: str = "STREAMCTL_"):
        """Load secrets from environment variables"""
        for key, value in os.environ.items():
            if key.startswith(prefix):
                secret_key = key[len(prefix):]
                self.secrets[secret_key] = value

class HealthMonitor:
    """Monitor application health"""
    
    def __init__(self):
        self.checks: Dict[str, Callable] = {}
        self.last_check_time = 0
        self.check_interval = 60
        
    def register_check(self, name: str, check_func: Callable):
        """Register health check"""
        self.checks[name] = check_func
        
    def run_checks(self) -> Dict[str, bool]:
        """Run all health checks"""
        results = {}
        
        for name, check_func in self.checks.items():
            try:
                results[name] = check_func()
            except Exception as e:
                logger.error(f"Health check {name} failed: {e}")
                results[name] = False
                
        self.last_check_time = time.time()
        return results
        
    def is_healthy(self) -> bool:
        """Check if application is healthy"""
        results = self.run_checks()
        return all(results.values())

class LogAggregator:
    """Aggregate logs from multiple sources"""
    
    def __init__(self):
        self.logs: List[Dict[str, Any]] = []
        
    def add_log(self, level: str, message: str, source: str, 
               metadata: Optional[Dict[str, Any]] = None):
        """Add log entry"""
        self.logs.append({
            "timestamp": time.time(),
            "level": level,
            "message": message,
            "source": source,
            "metadata": metadata or {}
        })
        
    def get_logs(self, level: Optional[str] = None, 
                source: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get filtered logs"""
        filtered = self.logs
        
        if level:
            filtered = [log for log in filtered if log["level"] == level]
            
        if source:
            filtered = [log for log in filtered if log["source"] == source]
            
        return filtered
        
    def export_logs(self, path: str):
        """Export logs to file"""
        with open(path, 'w') as f:
            for log in self.logs:
                f.write(json.dumps(log) + "\n")

class BackupManager:
    """Manage backups"""
    
    def __init__(self, backup_dir: str):
        self.backup_dir = backup_dir
        os.makedirs(backup_dir, exist_ok=True)
        
    def create_backup(self, name: str, data: Any):
        """Create backup"""
        timestamp = int(time.time())
        filename = f"{name}_{timestamp}.json"
        path = os.path.join(self.backup_dir, filename)
        
        with open(path, 'w') as f:
            json.dump(data, f, indent=2)
            
        logger.info(f"Created backup: {filename}")
        
    def list_backups(self, name: Optional[str] = None) -> List[str]:
        """List available backups"""
        backups = []
        
        for filename in os.listdir(self.backup_dir):
            if filename.endswith('.json'):
                if name is None or filename.startswith(name):
                    backups.append(filename)
                    
        return sorted(backups, reverse=True)
        
    def restore_backup(self, filename: str) -> Any:
        """Restore from backup"""
        path = os.path.join(self.backup_dir, filename)
        
        with open(path, 'r') as f:
            data = json.load(f)
            
        logger.info(f"Restored backup: {filename}")
        return data
        
    def cleanup_old_backups(self, retention_days: int = 7):
        """Delete old backups"""
        cutoff = time.time() - (retention_days * 86400)
        deleted = 0
        
        for filename in os.listdir(self.backup_dir):
            path = os.path.join(self.backup_dir, filename)
            if os.path.getmtime(path) < cutoff:
                os.remove(path)
                deleted += 1
                
        logger.info(f"Deleted {deleted} old backups")

class MigrationManager:
    """Manage data migrations"""
    
    def __init__(self):
        self.migrations: List[Dict[str, Any]] = []
        
    def add_migration(self, version: str, up_func: Callable, down_func: Callable):
        """Add migration"""
        self.migrations.append({
            "version": version,
            "up": up_func,
            "down": down_func,
            "applied": False
        })
        
    def migrate_up(self, target_version: Optional[str] = None):
        """Run migrations up to target version"""
        for migration in self.migrations:
            if migration["applied"]:
                continue
                
            if target_version and migration["version"] > target_version:
                break
                
            logger.info(f"Running migration: {migration['version']}")
            migration["up"]()
            migration["applied"] = True
            
    def migrate_down(self, target_version: str):
        """Rollback migrations to target version"""
        for migration in reversed(self.migrations):
            if not migration["applied"]:
                continue
                
            if migration["version"] <= target_version:
                break
                
            logger.info(f"Rolling back migration: {migration['version']}")
            migration["down"]()
            migration["applied"] = False

class PerformanceProfiler:
    """Profile application performance"""
    
    def __init__(self):
        self.profiles: Dict[str, List[float]] = {}
        
    def start_profile(self, name: str) -> float:
        """Start profiling"""
        return time.time()
        
    def end_profile(self, name: str, start_time: float):
        """End profiling"""
        duration = time.time() - start_time
        
        if name not in self.profiles:
            self.profiles[name] = []
            
        self.profiles[name].append(duration)
        
    def get_stats(self, name: str) -> Dict[str, float]:
        """Get profiling statistics"""
        if name not in self.profiles:
            return {}
            
        durations = self.profiles[name]
        
        return {
            "count": len(durations),
            "total": sum(durations),
            "avg": sum(durations) / len(durations),
            "min": min(durations),
            "max": max(durations)
        }

class ResourceMonitor:
    """Monitor system resources"""
    
    def get_cpu_usage(self) -> float:
        """Get CPU usage percentage"""
        return 45.5
        
    def get_memory_usage(self) -> Dict[str, int]:
        """Get memory usage"""
        return {
            "total": 8192,
            "used": 4096,
            "free": 4096
        }
        
    def get_disk_usage(self) -> Dict[str, int]:
        """Get disk usage"""
        return {
            "total": 102400,
            "used": 51200,
            "free": 51200
        }
        
    def get_network_stats(self) -> Dict[str, int]:
        """Get network statistics"""
        return {
            "bytes_sent": 1024000,
            "bytes_received": 2048000,
            "packets_sent": 1000,
            "packets_received": 2000
        }
