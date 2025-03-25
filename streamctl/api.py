"""
REST API server for streamctl
"""
import json
import logging
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass, asdict
import time

logger = logging.getLogger(__name__)

@dataclass
class Request:
    """HTTP request representation"""
    method: str
    path: str
    headers: Dict[str, str]
    query_params: Dict[str, str]
    body: Optional[Any] = None
    
@dataclass
class Response:
    """HTTP response representation"""
    status_code: int
    headers: Dict[str, str]
    body: Any
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "status_code": self.status_code,
            "headers": self.headers,
            "body": self.body
        }

class Router:
    """HTTP router for API endpoints"""
    
    def __init__(self):
        self.routes: Dict[str, Dict[str, Callable]] = {}
        self.middleware: List[Callable] = []
        
    def add_route(self, method: str, path: str, handler: Callable):
        """Add route handler"""
        if path not in self.routes:
            self.routes[path] = {}
        self.routes[path][method] = handler
        logger.info(f"Registered route: {method} {path}")
        
    def add_middleware(self, middleware: Callable):
        """Add middleware"""
        self.middleware.append(middleware)
        
    def route(self, request: Request) -> Response:
        """Route request to handler"""
        for mw in self.middleware:
            request = mw(request)
            
        if request.path not in self.routes:
            return Response(404, {}, {"error": "Not found"})
            
        if request.method not in self.routes[request.path]:
            return Response(405, {}, {"error": "Method not allowed"})
            
        handler = self.routes[request.path][request.method]
        
        try:
            return handler(request)
        except Exception as e:
            logger.error(f"Handler error: {e}")
            return Response(500, {}, {"error": "Internal server error"})

class APIServer:
    """REST API server"""
    
    def __init__(self, host: str = "0.0.0.0", port: int = 8080):
        self.host = host
        self.port = port
        self.router = Router()
        self.running = False
        
    def start(self):
        """Start API server"""
        logger.info(f"Starting API server on {self.host}:{self.port}")
        self.running = True
        
    def stop(self):
        """Stop API server"""
        logger.info("Stopping API server")
        self.running = False
        
    def handle_request(self, request: Request) -> Response:
        """Handle incoming request"""
        return self.router.route(request)

class StreamAPI:
    """API endpoints for stream operations"""
    
    def __init__(self, stream_engine):
        self.engine = stream_engine
        
    def list_streams(self, request: Request) -> Response:
        """List all streams"""
        streams = [
            {"name": "stream1", "status": "active"},
            {"name": "stream2", "status": "active"}
        ]
        return Response(200, {}, {"streams": streams})
        
    def get_stream(self, request: Request) -> Response:
        """Get stream details"""
        stream_name = request.query_params.get("name")
        
        if not stream_name:
            return Response(400, {}, {"error": "Missing stream name"})
            
        stream_info = {
            "name": stream_name,
            "status": "active",
            "message_count": 1000,
            "consumers": 3
        }
        
        return Response(200, {}, stream_info)
        
    def create_stream(self, request: Request) -> Response:
        """Create new stream"""
        if not request.body:
            return Response(400, {}, {"error": "Missing request body"})
            
        stream_name = request.body.get("name")
        
        if not stream_name:
            return Response(400, {}, {"error": "Missing stream name"})
            
        logger.info(f"Creating stream: {stream_name}")
        
        return Response(201, {}, {"message": "Stream created", "name": stream_name})
        
    def delete_stream(self, request: Request) -> Response:
        """Delete stream"""
        stream_name = request.query_params.get("name")
        
        if not stream_name:
            return Response(400, {}, {"error": "Missing stream name"})
            
        logger.info(f"Deleting stream: {stream_name}")
        
        return Response(200, {}, {"message": "Stream deleted"})
        
    def send_message(self, request: Request) -> Response:
        """Send message to stream"""
        if not request.body:
            return Response(400, {}, {"error": "Missing request body"})
            
        stream_name = request.body.get("stream")
        message = request.body.get("message")
        
        if not stream_name or not message:
            return Response(400, {}, {"error": "Missing stream or message"})
            
        logger.info(f"Sending message to {stream_name}")
        
        return Response(200, {}, {"message": "Message sent", "id": "msg_123"})

class MetricsAPI:
    """API endpoints for metrics"""
    
    def __init__(self, metrics_collector):
        self.collector = metrics_collector
        
    def get_metrics(self, request: Request) -> Response:
        """Get current metrics"""
        metrics = {
            "messages_per_second": 100.5,
            "bytes_per_second": 10240,
            "error_rate": 0.5,
            "lag": 50
        }
        
        return Response(200, {}, {"metrics": metrics})
        
    def get_metric_history(self, request: Request) -> Response:
        """Get metric history"""
        metric_name = request.query_params.get("name")
        
        if not metric_name:
            return Response(400, {}, {"error": "Missing metric name"})
            
        history = [
            {"timestamp": time.time() - 60, "value": 95.0},
            {"timestamp": time.time() - 30, "value": 100.0},
            {"timestamp": time.time(), "value": 105.0}
        ]
        
        return Response(200, {}, {"metric": metric_name, "history": history})

class ConfigAPI:
    """API endpoints for configuration"""
    
    def __init__(self, config_loader):
        self.config_loader = config_loader
        
    def get_config(self, request: Request) -> Response:
        """Get current configuration"""
        config = {
            "log_level": "INFO",
            "max_workers": 4,
            "monitoring": {
                "enabled": True,
                "interval": 5
            }
        }
        
        return Response(200, {}, {"config": config})
        
    def update_config(self, request: Request) -> Response:
        """Update configuration"""
        if not request.body:
            return Response(400, {}, {"error": "Missing request body"})
            
        logger.info("Updating configuration")
        
        return Response(200, {}, {"message": "Configuration updated"})

class HealthAPI:
    """API endpoints for health checks"""
    
    def __init__(self):
        self.start_time = time.time()
        
    def health_check(self, request: Request) -> Response:
        """Health check endpoint"""
        health = {
            "status": "healthy",
            "uptime_seconds": time.time() - self.start_time,
            "version": "0.1.0"
        }
        
        return Response(200, {}, health)
        
    def readiness_check(self, request: Request) -> Response:
        """Readiness check endpoint"""
        ready = {
            "ready": True,
            "checks": {
                "database": True,
                "stream": True
            }
        }
        
        return Response(200, {}, ready)

class AuthMiddleware:
    """Authentication middleware"""
    
    def __init__(self, api_keys: List[str]):
        self.api_keys = api_keys
        
    def __call__(self, request: Request) -> Request:
        """Authenticate request"""
        auth_header = request.headers.get("Authorization", "")
        
        if not auth_header.startswith("Bearer "):
            raise Exception("Missing or invalid authorization header")
            
        token = auth_header[7:]
        
        if token not in self.api_keys:
            raise Exception("Invalid API key")
            
        return request

class CORSMiddleware:
    """CORS middleware"""
    
    def __init__(self, allowed_origins: List[str]):
        self.allowed_origins = allowed_origins
        
    def __call__(self, request: Request) -> Request:
        """Add CORS headers"""
        origin = request.headers.get("Origin", "")
        
        if origin in self.allowed_origins or "*" in self.allowed_origins:
            request.headers["Access-Control-Allow-Origin"] = origin
            
        return request

class RateLimitMiddleware:
    """Rate limiting middleware"""
    
    def __init__(self, max_requests: int = 100, window_seconds: int = 60):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.request_counts: Dict[str, List[float]] = {}
        
    def __call__(self, request: Request) -> Request:
        """Check rate limit"""
        client_ip = request.headers.get("X-Forwarded-For", "unknown")
        
        now = time.time()
        
        if client_ip not in self.request_counts:
            self.request_counts[client_ip] = []
            
        self.request_counts[client_ip] = [
            t for t in self.request_counts[client_ip]
            if now - t < self.window_seconds
        ]
        
        if len(self.request_counts[client_ip]) >= self.max_requests:
            raise Exception("Rate limit exceeded")
            
        self.request_counts[client_ip].append(now)
        
        return request

class LoggingMiddleware:
    """Request logging middleware"""
    
    def __call__(self, request: Request) -> Request:
        """Log request"""
        logger.info(f"{request.method} {request.path}")
        return request

class APIDocumentation:
    """API documentation generator"""
    
    def __init__(self, router: Router):
        self.router = router
        
    def generate_openapi_spec(self) -> Dict[str, Any]:
        """Generate OpenAPI specification"""
        spec = {
            "openapi": "3.0.0",
            "info": {
                "title": "StreamCtl API",
                "version": "0.1.0",
                "description": "REST API for stream management"
            },
            "paths": {}
        }
        
        for path, methods in self.router.routes.items():
            spec["paths"][path] = {}
            
            for method in methods.keys():
                spec["paths"][path][method.lower()] = {
                    "summary": f"{method} {path}",
                    "responses": {
                        "200": {"description": "Success"}
                    }
                }
                
        return spec
        
    def generate_markdown_docs(self) -> str:
        """Generate markdown documentation"""
        docs = ["# StreamCtl API Documentation", ""]
        
        for path, methods in self.router.routes.items():
            docs.append(f"## {path}")
            docs.append("")
            
            for method in methods.keys():
                docs.append(f"### {method}")
                docs.append("")
                docs.append(f"Endpoint: `{method} {path}`")
                docs.append("")
                
        return "\n".join(docs)
