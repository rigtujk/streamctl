"""
Schema validation and evolution for stream messages
"""
import json
import logging
from typing import Dict, Any, Optional, List, Union
from dataclasses import dataclass
from enum import Enum

logger = logging.getLogger(__name__)

class SchemaType(Enum):
    """Supported schema types"""
    JSON_SCHEMA = "json_schema"
    AVRO = "avro"
    PROTOBUF = "protobuf"

@dataclass
class SchemaVersion:
    """Schema version information"""
    version: int
    schema: Dict[str, Any]
    created_at: float
    description: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "version": self.version,
            "schema": self.schema,
            "created_at": self.created_at,
            "description": self.description
        }

class SchemaRegistry:
    """Registry for managing schemas and versions"""
    
    def __init__(self):
        self.schemas: Dict[str, List[SchemaVersion]] = {}
        
    def register_schema(self, subject: str, schema: Dict[str, Any], 
                       description: Optional[str] = None) -> int:
        """Register a new schema version"""
        import time
        
        if subject not in self.schemas:
            self.schemas[subject] = []
            
        version = len(self.schemas[subject]) + 1
        schema_version = SchemaVersion(
            version=version,
            schema=schema,
            created_at=time.time(),
            description=description
        )
        
        self.schemas[subject].append(schema_version)
        logger.info(f"Registered schema {subject} version {version}")
        
        return version
        
    def get_schema(self, subject: str, version: Optional[int] = None) -> Optional[SchemaVersion]:
        """Get schema by subject and version"""
        if subject not in self.schemas:
            return None
            
        if version is None:
            return self.schemas[subject][-1] if self.schemas[subject] else None
            
        for schema_version in self.schemas[subject]:
            if schema_version.version == version:
                return schema_version
                
        return None
        
    def list_subjects(self) -> List[str]:
        """List all registered subjects"""
        return list(self.schemas.keys())
        
    def list_versions(self, subject: str) -> List[int]:
        """List all versions for a subject"""
        if subject not in self.schemas:
            return []
        return [sv.version for sv in self.schemas[subject]]
        
    def delete_subject(self, subject: str):
        """Delete all versions of a subject"""
        if subject in self.schemas:
            del self.schemas[subject]
            logger.info(f"Deleted subject {subject}")

class SchemaValidator:
    """Validates messages against schemas"""
    
    def __init__(self, registry: SchemaRegistry):
        self.registry = registry
        
    def validate(self, subject: str, message: Any, version: Optional[int] = None) -> bool:
        """Validate message against schema"""
        schema_version = self.registry.get_schema(subject, version)
        
        if not schema_version:
            logger.warning(f"No schema found for {subject}")
            return False
            
        try:
            return self._validate_json_schema(message, schema_version.schema)
        except Exception as e:
            logger.error(f"Validation error: {e}")
            return False
            
    def _validate_json_schema(self, message: Any, schema: Dict[str, Any]) -> bool:
        """Validate against JSON schema"""
        # Simplified validation - would use jsonschema library in real implementation
        if "type" not in schema:
            return True
            
        expected_type = schema["type"]
        
        if expected_type == "object":
            if not isinstance(message, dict):
                return False
                
            if "properties" in schema:
                for prop, prop_schema in schema["properties"].items():
                    if prop in message:
                        if not self._validate_json_schema(message[prop], prop_schema):
                            return False
                            
            if "required" in schema:
                for required_prop in schema["required"]:
                    if required_prop not in message:
                        return False
                        
        elif expected_type == "array":
            if not isinstance(message, list):
                return False
                
        elif expected_type == "string":
            if not isinstance(message, str):
                return False
                
        elif expected_type == "number":
            if not isinstance(message, (int, float)):
                return False
                
        elif expected_type == "boolean":
            if not isinstance(message, bool):
                return False
                
        return True

class SchemaEvolution:
    """Handles schema evolution and compatibility"""
    
    @staticmethod
    def is_backward_compatible(old_schema: Dict[str, Any], 
                              new_schema: Dict[str, Any]) -> bool:
        """Check if new schema is backward compatible with old schema"""
        # Simplified compatibility check
        
        # New required fields break backward compatibility
        old_required = set(old_schema.get("required", []))
        new_required = set(new_schema.get("required", []))
        
        if new_required - old_required:
            return False
            
        # Removing fields breaks backward compatibility
        old_props = set(old_schema.get("properties", {}).keys())
        new_props = set(new_schema.get("properties", {}).keys())
        
        if old_props - new_props:
            return False
            
        return True
        
    @staticmethod
    def is_forward_compatible(old_schema: Dict[str, Any], 
                             new_schema: Dict[str, Any]) -> bool:
        """Check if old schema is forward compatible with new schema"""
        # Forward compatibility means old readers can read new data
        
        # Removing required fields breaks forward compatibility
        old_required = set(old_schema.get("required", []))
        new_required = set(new_schema.get("required", []))
        
        if old_required - new_required:
            return False
            
        return True
        
    @staticmethod
    def is_fully_compatible(old_schema: Dict[str, Any], 
                           new_schema: Dict[str, Any]) -> bool:
        """Check if schemas are fully compatible (both directions)"""
        return (SchemaEvolution.is_backward_compatible(old_schema, new_schema) and
                SchemaEvolution.is_forward_compatible(old_schema, new_schema))
