"""
Security utilities for streamctl
"""
import os
import hmac
import hashlib
import logging
from typing import Optional, Dict, Any
from dataclasses import dataclass

logger = logging.getLogger(__name__)

@dataclass
class Credentials:
    """Credentials for authentication"""
    username: str
    password: Optional[str] = None
    token: Optional[str] = None
    api_key: Optional[str] = None
    
    def mask_password(self) -> str:
        """Return masked password for logging"""
        if not self.password:
            return "None"
        return "*" * len(self.password)

class CredentialManager:
    """Manages credentials securely"""
    
    def __init__(self):
        self.credentials: Dict[str, Credentials] = {}
        
    def store(self, name: str, credentials: Credentials):
        """Store credentials"""
        self.credentials[name] = credentials
        logger.info(f"Stored credentials for {name}")
        
    def retrieve(self, name: str) -> Optional[Credentials]:
        """Retrieve credentials"""
        return self.credentials.get(name)
        
    def delete(self, name: str):
        """Delete credentials"""
        if name in self.credentials:
            del self.credentials[name]
            logger.info(f"Deleted credentials for {name}")
            
    def list_names(self) -> list:
        """List all credential names"""
        return list(self.credentials.keys())

class MessageSigner:
    """Signs and verifies messages"""
    
    def __init__(self, secret_key: str):
        self.secret_key = secret_key.encode()
        
    def sign(self, message: str) -> str:
        """Sign a message"""
        signature = hmac.new(
            self.secret_key,
            message.encode(),
            hashlib.sha256
        ).hexdigest()
        return signature
        
    def verify(self, message: str, signature: str) -> bool:
        """Verify message signature"""
        expected_signature = self.sign(message)
        return hmac.compare_digest(expected_signature, signature)

class TokenGenerator:
    """Generates secure tokens"""
    
    @staticmethod
    def generate(length: int = 32) -> str:
        """Generate random token"""
        return os.urandom(length).hex()
        
    @staticmethod
    def generate_api_key(prefix: str = "sk") -> str:
        """Generate API key with prefix"""
        token = TokenGenerator.generate(24)
        return f"{prefix}_{token}"

class EncryptionHelper:
    """Helper for encrypting sensitive data"""
    
    @staticmethod
    def hash_password(password: str, salt: Optional[str] = None) -> tuple:
        """Hash password with salt"""
        if salt is None:
            salt = os.urandom(32).hex()
            
        hashed = hashlib.pbkdf2_hmac(
            'sha256',
            password.encode(),
            salt.encode(),
            100000
        ).hex()
        
        return hashed, salt
        
    @staticmethod
    def verify_password(password: str, hashed: str, salt: str) -> bool:
        """Verify password against hash"""
        new_hash, _ = EncryptionHelper.hash_password(password, salt)
        return hmac.compare_digest(new_hash, hashed)

class AccessControl:
    """Simple role-based access control"""
    
    def __init__(self):
        self.roles: Dict[str, set] = {}
        self.user_roles: Dict[str, set] = {}
        
    def define_role(self, role: str, permissions: set):
        """Define a role with permissions"""
        self.roles[role] = permissions
        logger.info(f"Defined role {role} with {len(permissions)} permissions")
        
    def assign_role(self, user: str, role: str):
        """Assign role to user"""
        if role not in self.roles:
            raise ValueError(f"Unknown role: {role}")
            
        if user not in self.user_roles:
            self.user_roles[user] = set()
            
        self.user_roles[user].add(role)
        logger.info(f"Assigned role {role} to user {user}")
        
    def check_permission(self, user: str, permission: str) -> bool:
        """Check if user has permission"""
        if user not in self.user_roles:
            return False
            
        for role in self.user_roles[user]:
            if permission in self.roles.get(role, set()):
                return True
                
        return False
        
    def get_user_permissions(self, user: str) -> set:
        """Get all permissions for user"""
        permissions = set()
        
        for role in self.user_roles.get(user, set()):
            permissions.update(self.roles.get(role, set()))
            
        return permissions

class AuditLogger:
    """Logs security-relevant events"""
    
    def __init__(self, log_file: Optional[str] = None):
        self.log_file = log_file
        
    def log_event(self, event_type: str, user: str, resource: str, 
                  action: str, success: bool, details: Optional[Dict[str, Any]] = None):
        """Log security event"""
        import time
        import json
        
        event = {
            "timestamp": time.time(),
            "event_type": event_type,
            "user": user,
            "resource": resource,
            "action": action,
            "success": success,
            "details": details or {}
        }
        
        log_message = json.dumps(event)
        logger.info(f"AUDIT: {log_message}")
        
        if self.log_file:
            with open(self.log_file, 'a') as f:
                f.write(log_message + "\n")
                
    def log_authentication(self, user: str, success: bool, method: str = "password"):
        """Log authentication attempt"""
        self.log_event(
            event_type="authentication",
            user=user,
            resource="system",
            action="login",
            success=success,
            details={"method": method}
        )
        
    def log_authorization(self, user: str, resource: str, action: str, success: bool):
        """Log authorization check"""
        self.log_event(
            event_type="authorization",
            user=user,
            resource=resource,
            action=action,
            success=success
        )
