"""
Integration connectors for external systems
"""
import logging
from typing import Any, Dict, List, Optional
import json
import time

logger = logging.getLogger(__name__)

class Connector:
    """Base connector class"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.connected = False
        
    def connect(self):
        """Establish connection"""
        raise NotImplementedError
        
    def disconnect(self):
        """Close connection"""
        raise NotImplementedError
        
    def send(self, data: Any):
        """Send data"""
        raise NotImplementedError
        
    def receive(self) -> Any:
        """Receive data"""
        raise NotImplementedError

class HTTPConnector(Connector):
    """HTTP/REST API connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.base_url = config.get("base_url")
        self.headers = config.get("headers", {})
        self.timeout = config.get("timeout", 30)
        
    def connect(self):
        """Connect to HTTP endpoint"""
        logger.info(f"Connecting to {self.base_url}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Send HTTP request"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Sending HTTP request: {data}")
        time.sleep(0.01)
        
    def receive(self) -> Any:
        """Receive HTTP response"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        return {"status": "ok", "data": "response"}
        
    def get(self, endpoint: str, params: Optional[Dict] = None) -> Any:
        """HTTP GET request"""
        logger.debug(f"GET {endpoint}")
        return {"data": "response"}
        
    def post(self, endpoint: str, data: Any) -> Any:
        """HTTP POST request"""
        logger.debug(f"POST {endpoint}")
        return {"status": "created"}
        
    def put(self, endpoint: str, data: Any) -> Any:
        """HTTP PUT request"""
        logger.debug(f"PUT {endpoint}")
        return {"status": "updated"}
        
    def delete(self, endpoint: str) -> Any:
        """HTTP DELETE request"""
        logger.debug(f"DELETE {endpoint}")
        return {"status": "deleted"}

class DatabaseConnector(Connector):
    """Database connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.host = config.get("host")
        self.port = config.get("port")
        self.database = config.get("database")
        self.username = config.get("username")
        self.password = config.get("password")
        self.connection = None
        
    def connect(self):
        """Connect to database"""
        logger.info(f"Connecting to database {self.database} at {self.host}:{self.port}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect from database"""
        if self.connection:
            self.connection = None
        self.connected = False
        
    def send(self, data: Any):
        """Insert data into database"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Inserting data: {data}")
        
    def receive(self) -> Any:
        """Query data from database"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        return []
        
    def execute_query(self, query: str, params: Optional[tuple] = None) -> List[Any]:
        """Execute SQL query"""
        logger.debug(f"Executing query: {query}")
        return []
        
    def execute_update(self, query: str, params: Optional[tuple] = None) -> int:
        """Execute SQL update"""
        logger.debug(f"Executing update: {query}")
        return 0
        
    def batch_insert(self, table: str, records: List[Dict[str, Any]]):
        """Batch insert records"""
        logger.debug(f"Batch inserting {len(records)} records into {table}")

class FileConnector(Connector):
    """File system connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.base_path = config.get("base_path")
        self.file_format = config.get("format", "json")
        
    def connect(self):
        """Connect to file system"""
        logger.info(f"Connecting to file system at {self.base_path}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Write data to file"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Writing data to file")
        
    def receive(self) -> Any:
        """Read data from file"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        return {}
        
    def write_file(self, filename: str, data: Any):
        """Write data to specific file"""
        logger.debug(f"Writing to {filename}")
        
    def read_file(self, filename: str) -> Any:
        """Read data from specific file"""
        logger.debug(f"Reading from {filename}")
        return {}
        
    def list_files(self, pattern: Optional[str] = None) -> List[str]:
        """List files matching pattern"""
        return []

class S3Connector(Connector):
    """AWS S3 connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.bucket = config.get("bucket")
        self.region = config.get("region", "us-east-1")
        self.access_key = config.get("access_key")
        self.secret_key = config.get("secret_key")
        
    def connect(self):
        """Connect to S3"""
        logger.info(f"Connecting to S3 bucket {self.bucket}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Upload data to S3"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Uploading to S3")
        
    def receive(self) -> Any:
        """Download data from S3"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        return {}
        
    def upload_file(self, key: str, data: bytes):
        """Upload file to S3"""
        logger.debug(f"Uploading {key} to S3")
        
    def download_file(self, key: str) -> bytes:
        """Download file from S3"""
        logger.debug(f"Downloading {key} from S3")
        return b""
        
    def list_objects(self, prefix: Optional[str] = None) -> List[str]:
        """List objects in bucket"""
        return []

class WebhookConnector(Connector):
    """Webhook connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.webhook_url = config.get("webhook_url")
        self.secret = config.get("secret")
        
    def connect(self):
        """Connect webhook"""
        logger.info(f"Setting up webhook to {self.webhook_url}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Send webhook notification"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Sending webhook: {data}")
        
    def receive(self) -> Any:
        """Receive webhook data"""
        return {}
        
    def verify_signature(self, payload: str, signature: str) -> bool:
        """Verify webhook signature"""
        import hmac
        import hashlib
        
        if not self.secret:
            return True
            
        expected = hmac.new(
            self.secret.encode(),
            payload.encode(),
            hashlib.sha256
        ).hexdigest()
        
        return hmac.compare_digest(expected, signature)

class EmailConnector(Connector):
    """Email connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.smtp_host = config.get("smtp_host")
        self.smtp_port = config.get("smtp_port", 587)
        self.username = config.get("username")
        self.password = config.get("password")
        self.from_address = config.get("from_address")
        
    def connect(self):
        """Connect to SMTP server"""
        logger.info(f"Connecting to SMTP server {self.smtp_host}:{self.smtp_port}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Send email"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Sending email")
        
    def receive(self) -> Any:
        """Receive email (not typically used)"""
        return {}
        
    def send_email(self, to: str, subject: str, body: str, 
                   html: bool = False):
        """Send email message"""
        logger.debug(f"Sending email to {to}: {subject}")

class SlackConnector(Connector):
    """Slack connector"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.webhook_url = config.get("webhook_url")
        self.token = config.get("token")
        self.channel = config.get("channel")
        
    def connect(self):
        """Connect to Slack"""
        logger.info(f"Connecting to Slack channel {self.channel}")
        self.connected = True
        
    def disconnect(self):
        """Disconnect"""
        self.connected = False
        
    def send(self, data: Any):
        """Send Slack message"""
        if not self.connected:
            raise RuntimeError("Not connected")
            
        logger.debug(f"Sending Slack message")
        
    def receive(self) -> Any:
        """Receive Slack message"""
        return {}
        
    def send_message(self, text: str, attachments: Optional[List] = None):
        """Send message to Slack"""
        logger.debug(f"Sending to Slack: {text}")
        
    def send_file(self, filename: str, content: bytes):
        """Upload file to Slack"""
        logger.debug(f"Uploading file to Slack: {filename}")

class ConnectorFactory:
    """Factory for creating connectors"""
    
    CONNECTOR_TYPES = {
        "http": HTTPConnector,
        "database": DatabaseConnector,
        "file": FileConnector,
        "s3": S3Connector,
        "webhook": WebhookConnector,
        "email": EmailConnector,
        "slack": SlackConnector
    }
    
    @classmethod
    def create(cls, connector_type: str, config: Dict[str, Any]) -> Connector:
        """Create connector instance"""
        if connector_type not in cls.CONNECTOR_TYPES:
            raise ValueError(f"Unknown connector type: {connector_type}")
            
        connector_class = cls.CONNECTOR_TYPES[connector_type]
        return connector_class(config)
        
    @classmethod
    def register_connector(cls, name: str, connector_class: type):
        """Register custom connector"""
        cls.CONNECTOR_TYPES[name] = connector_class

class ConnectorManager:
    """Manages multiple connectors"""
    
    def __init__(self):
        self.connectors: Dict[str, Connector] = {}
        
    def add_connector(self, name: str, connector: Connector):
        """Add connector"""
        self.connectors[name] = connector
        
    def get_connector(self, name: str) -> Optional[Connector]:
        """Get connector by name"""
        return self.connectors.get(name)
        
    def connect_all(self):
        """Connect all connectors"""
        for name, connector in self.connectors.items():
            try:
                connector.connect()
                logger.info(f"Connected: {name}")
            except Exception as e:
                logger.error(f"Failed to connect {name}: {e}")
                
    def disconnect_all(self):
        """Disconnect all connectors"""
        for name, connector in self.connectors.items():
            try:
                connector.disconnect()
                logger.info(f"Disconnected: {name}")
            except Exception as e:
                logger.error(f"Failed to disconnect {name}: {e}")

class DataBridge:
    """Bridge data between connectors"""
    
    def __init__(self, source: Connector, destination: Connector):
        self.source = source
        self.destination = destination
        
    def transfer(self, transform: Optional[callable] = None):
        """Transfer data from source to destination"""
        data = self.source.receive()
        
        if transform:
            data = transform(data)
            
        self.destination.send(data)
        
    def batch_transfer(self, batch_size: int = 100, 
                      transform: Optional[callable] = None):
        """Transfer data in batches"""
        batch = []
        
        for i in range(batch_size):
            data = self.source.receive()
            if data:
                if transform:
                    data = transform(data)
                batch.append(data)
                
        if batch:
            for item in batch:
                self.destination.send(item)
