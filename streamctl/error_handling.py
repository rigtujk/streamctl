"""
Comprehensive error handling and recovery
"""
import time
import logging
from typing import Any, Callable, Dict, List, Optional
from dataclasses import dataclass
from enum import Enum

logger = logging.getLogger(__name__)

class ErrorSeverity(Enum):
    """Error severity levels"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

@dataclass
class ErrorContext:
    """Context information for errors"""
    error_type: str
    message: str
    severity: ErrorSeverity
    timestamp: float
    component: str
    operation: str
    metadata: Dict[str, Any]
    stack_trace: Optional[str] = None
    
class StreamError(Exception):
    """Base exception for stream processing errors"""
    def __init__(self, message: str, context: Optional[ErrorContext] = None):
        super().__init__(message)
        self.context = context

class ConnectionError(StreamError):
    """Connection related errors"""
    pass

class ProcessingError(StreamError):
    """Data processing errors"""
    pass

class ValidationError(StreamError):
    """Data validation errors"""
    pass

class TimeoutError(StreamError):
    """Timeout errors"""
    pass

class ResourceError(StreamError):
    """Resource exhaustion errors"""
    pass

class ErrorHandler:
    """Handles errors with configurable strategies"""
    
    def __init__(self):
        self.handlers: Dict[str, Callable] = {}
        self.error_log: List[ErrorContext] = []
        self.error_counts: Dict[str, int] = {}
        
    def register_handler(self, error_type: str, handler: Callable):
        """Register error handler for specific error type"""
        self.handlers[error_type] = handler
        logger.info(f"Registered handler for {error_type}")
        
    def handle_error(self, error: Exception, context: ErrorContext) -> bool:
        """Handle error with registered handler"""
        self.error_log.append(context)
        self.error_counts[context.error_type] = self.error_counts.get(context.error_type, 0) + 1
        
        error_type = context.error_type
        
        if error_type in self.handlers:
            try:
                return self.handlers[error_type](error, context)
            except Exception as e:
                logger.error(f"Error handler failed: {e}")
                return False
        else:
            logger.warning(f"No handler registered for {error_type}")
            return False
            
    def get_error_stats(self) -> Dict[str, Any]:
        """Get error statistics"""
        return {
            "total_errors": len(self.error_log),
            "error_counts": self.error_counts,
            "recent_errors": self.error_log[-10:]
        }

class RetryStrategy:
    """Configurable retry strategy"""
    
    def __init__(self, max_retries: int = 3, base_delay: float = 1.0, 
                 max_delay: float = 60.0, exponential: bool = True):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential = exponential
        
    def should_retry(self, attempt: int, error: Exception) -> bool:
        """Determine if operation should be retried"""
        if attempt >= self.max_retries:
            return False
            
        if isinstance(error, (ValidationError, ResourceError)):
            return False
            
        return True
        
    def get_delay(self, attempt: int) -> float:
        """Calculate delay before next retry"""
        if self.exponential:
            delay = self.base_delay * (2 ** attempt)
        else:
            delay = self.base_delay
            
        return min(delay, self.max_delay)
        
    def execute_with_retry(self, func: Callable, *args, **kwargs) -> Any:
        """Execute function with retry logic"""
        last_error = None
        
        for attempt in range(self.max_retries + 1):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                last_error = e
                
                if not self.should_retry(attempt, e):
                    raise
                    
                if attempt < self.max_retries:
                    delay = self.get_delay(attempt)
                    logger.warning(f"Attempt {attempt + 1} failed, retrying in {delay}s: {e}")
                    time.sleep(delay)
                    
        raise last_error

class FallbackStrategy:
    """Fallback strategy for failed operations"""
    
    def __init__(self):
        self.fallbacks: Dict[str, Callable] = {}
        
    def register_fallback(self, operation: str, fallback: Callable):
        """Register fallback for operation"""
        self.fallbacks[operation] = fallback
        
    def execute_with_fallback(self, operation: str, primary: Callable, 
                             *args, **kwargs) -> Any:
        """Execute with fallback on failure"""
        try:
            return primary(*args, **kwargs)
        except Exception as e:
            logger.warning(f"Primary operation failed: {e}, using fallback")
            
            if operation in self.fallbacks:
                return self.fallbacks[operation](*args, **kwargs)
            else:
                raise

class ErrorRecovery:
    """Automatic error recovery"""
    
    def __init__(self):
        self.recovery_actions: Dict[str, List[Callable]] = {}
        
    def register_recovery_action(self, error_type: str, action: Callable):
        """Register recovery action for error type"""
        if error_type not in self.recovery_actions:
            self.recovery_actions[error_type] = []
        self.recovery_actions[error_type].append(action)
        
    def attempt_recovery(self, error_type: str, context: ErrorContext) -> bool:
        """Attempt to recover from error"""
        if error_type not in self.recovery_actions:
            return False
            
        for action in self.recovery_actions[error_type]:
            try:
                action(context)
                logger.info(f"Recovery action succeeded for {error_type}")
                return True
            except Exception as e:
                logger.error(f"Recovery action failed: {e}")
                
        return False

class DeadLetterHandler:
    """Handles messages that cannot be processed"""
    
    def __init__(self, max_retries: int = 3):
        self.max_retries = max_retries
        self.dead_letters: List[Dict[str, Any]] = []
        self.retry_counts: Dict[str, int] = {}
        
    def add_message(self, message: Any, error: Exception, context: ErrorContext):
        """Add message to dead letter queue"""
        message_id = str(hash(str(message)))
        
        self.retry_counts[message_id] = self.retry_counts.get(message_id, 0) + 1
        
        if self.retry_counts[message_id] >= self.max_retries:
            self.dead_letters.append({
                "message": message,
                "error": str(error),
                "context": context,
                "retry_count": self.retry_counts[message_id],
                "timestamp": time.time()
            })
            logger.warning(f"Message moved to dead letter queue after {self.max_retries} retries")
            return True
        else:
            return False
            
    def get_dead_letters(self) -> List[Dict[str, Any]]:
        """Get all dead letter messages"""
        return self.dead_letters
        
    def retry_dead_letter(self, index: int, processor: Callable) -> bool:
        """Retry processing a dead letter message"""
        if index >= len(self.dead_letters):
            return False
            
        dead_letter = self.dead_letters[index]
        
        try:
            processor(dead_letter["message"])
            self.dead_letters.pop(index)
            return True
        except Exception as e:
            logger.error(f"Dead letter retry failed: {e}")
            return False

class ErrorAggregator:
    """Aggregates and analyzes errors"""
    
    def __init__(self, window_seconds: int = 300):
        self.window_seconds = window_seconds
        self.errors: List[ErrorContext] = []
        
    def add_error(self, context: ErrorContext):
        """Add error to aggregator"""
        self.errors.append(context)
        self._cleanup_old_errors()
        
    def _cleanup_old_errors(self):
        """Remove errors outside time window"""
        cutoff = time.time() - self.window_seconds
        self.errors = [e for e in self.errors if e.timestamp >= cutoff]
        
    def get_error_rate(self) -> float:
        """Calculate error rate per second"""
        self._cleanup_old_errors()
        return len(self.errors) / self.window_seconds if self.window_seconds > 0 else 0
        
    def get_top_errors(self, limit: int = 10) -> List[tuple]:
        """Get most common errors"""
        error_counts = {}
        
        for error in self.errors:
            key = error.error_type
            error_counts[key] = error_counts.get(key, 0) + 1
            
        sorted_errors = sorted(error_counts.items(), key=lambda x: x[1], reverse=True)
        return sorted_errors[:limit]
        
    def get_errors_by_component(self) -> Dict[str, int]:
        """Get error counts by component"""
        component_errors = {}
        
        for error in self.errors:
            component = error.component
            component_errors[component] = component_errors.get(component, 0) + 1
            
        return component_errors

class ErrorNotifier:
    """Notifies about errors"""
    
    def __init__(self):
        self.notification_handlers: List[Callable] = []
        self.notification_threshold = ErrorSeverity.HIGH
        
    def add_handler(self, handler: Callable):
        """Add notification handler"""
        self.notification_handlers.append(handler)
        
    def notify(self, context: ErrorContext):
        """Send error notification"""
        if context.severity.value >= self.notification_threshold.value:
            for handler in self.notification_handlers:
                try:
                    handler(context)
                except Exception as e:
                    logger.error(f"Notification handler failed: {e}")

class ErrorReporter:
    """Generates error reports"""
    
    def __init__(self, aggregator: ErrorAggregator):
        self.aggregator = aggregator
        
    def generate_report(self) -> str:
        """Generate error report"""
        report = ["Error Report", "=" * 50, ""]
        
        report.append(f"Error Rate: {self.aggregator.get_error_rate():.2f} errors/sec")
        report.append("")
        
        report.append("Top Errors:")
        for error_type, count in self.aggregator.get_top_errors():
            report.append(f"  {error_type}: {count}")
        report.append("")
        
        report.append("Errors by Component:")
        for component, count in self.aggregator.get_errors_by_component().items():
            report.append(f"  {component}: {count}")
            
        return "\n".join(report)
