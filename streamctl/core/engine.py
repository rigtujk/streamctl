"""
Core stream processing engine
"""
import asyncio
import logging
from typing import Dict, Any, Callable, Optional, List
from dataclasses import dataclass, field
from enum import Enum
import time
from concurrent.futures import ThreadPoolExecutor

logger = logging.getLogger(__name__)

class StreamState(Enum):
    IDLE = "idle"
    RUNNING = "running"
    PAUSED = "paused"
    ERROR = "error"
    STOPPED = "stopped"

@dataclass
class StreamMetrics:
    """Metrics for stream processing"""
    messages_processed: int = 0
    messages_failed: int = 0
    bytes_processed: int = 0
    processing_time_ms: float = 0.0
    last_message_time: Optional[float] = None
    error_count: int = 0
    backpressure_events: int = 0
    
    def record_message(self, size_bytes: int, processing_time_ms: float, success: bool = True):
        """Record a processed message"""
        if success:
            self.messages_processed += 1
            self.bytes_processed += size_bytes
        else:
            self.messages_failed += 1
            self.error_count += 1
            
        self.processing_time_ms += processing_time_ms
        self.last_message_time = time.time()
        
    def get_throughput(self, window_seconds: float = 60.0) -> float:
        """Calculate messages per second"""
        if not self.last_message_time:
            return 0.0
        elapsed = time.time() - self.last_message_time
        if elapsed > window_seconds:
            return 0.0
        return self.messages_processed / max(elapsed, 1.0)
        
    def get_error_rate(self) -> float:
        """Calculate error rate as percentage"""
        total = self.messages_processed + self.messages_failed
        if total == 0:
            return 0.0
        return (self.messages_failed / total) * 100.0

@dataclass
class TransformConfig:
    """Configuration for stream transformation"""
    input_conn: Dict[str, Any]
    output_conn: Dict[str, Any]
    filter_expr: Optional[str] = None
    transform_func: Optional[str] = None
    batch_size: int = 100
    max_retries: int = 3
    retry_delay_ms: int = 1000
    dead_letter_queue: Optional[str] = None
    enable_metrics: bool = True
    backpressure_threshold: int = 10000

class StreamEngine:
    """Main stream processing engine"""
    
    def __init__(self, max_workers: int = 4):
        self.max_workers = max_workers
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self.transformers: Dict[str, 'StreamTransformer'] = {}
        self.state = StreamState.IDLE
        
    def create_transformer(self, **kwargs) -> 'StreamTransformer':
        """Create a new stream transformer"""
        config = TransformConfig(**kwargs)
        transformer = StreamTransformer(config, self.executor)
        transformer_id = f"transformer_{len(self.transformers)}"
        self.transformers[transformer_id] = transformer
        return transformer
        
    def shutdown(self):
        """Shutdown the engine and all transformers"""
        logger.info("Shutting down stream engine")
        for transformer in self.transformers.values():
            transformer.stop()
        self.executor.shutdown(wait=True)

class StreamTransformer:
    """Handles transformation and forwarding of streams"""
    
    def __init__(self, config: TransformConfig, executor: ThreadPoolExecutor):
        self.config = config
        self.executor = executor
        self.state = StreamState.IDLE
        self.metrics = StreamMetrics()
        self.filter_func = self._compile_filter(config.filter_expr)
        self.transform_func = self._compile_transform(config.transform_func)
        self.buffer: List[Any] = []
        self.buffer_lock = asyncio.Lock()
        
    def _compile_filter(self, expr: Optional[str]) -> Optional[Callable]:
        """Compile filter expression to callable"""
        if not expr:
            return None
            
        # Simple key=value filter
        if "=" in expr:
            key, value = expr.split("=", 1)
            return lambda msg: msg.get(key) == value
            
        # More complex expressions would go here
        return None
        
    def _compile_transform(self, func_str: Optional[str]) -> Optional[Callable]:
        """Compile transform function"""
        if not func_str:
            return None
            
        # Simple field mapping: "field1->field2"
        if "->" in func_str:
            src, dst = func_str.split("->", 1)
            return lambda msg: {**msg, dst: msg.get(src)}
            
        return None
        
    async def _process_message(self, message: Any) -> Optional[Any]:
        """Process a single message through filter and transform"""
        start_time = time.time()
        
        try:
            # Apply filter
            if self.filter_func and not self.filter_func(message):
                return None
                
            # Apply transform
            if self.transform_func:
                message = self.transform_func(message)
                
            processing_time = (time.time() - start_time) * 1000
            self.metrics.record_message(
                size_bytes=len(str(message)),
                processing_time_ms=processing_time,
                success=True
            )
            
            return message
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            processing_time = (time.time() - start_time) * 1000
            self.metrics.record_message(
                size_bytes=0,
                processing_time_ms=processing_time,
                success=False
            )
            return None
            
    async def _flush_buffer(self, output_client):
        """Flush buffered messages to output"""
        async with self.buffer_lock:
            if not self.buffer:
                return
                
            try:
                await output_client.send_batch(self.buffer)
                logger.debug(f"Flushed {len(self.buffer)} messages")
                self.buffer.clear()
            except Exception as e:
                logger.error(f"Error flushing buffer: {e}")
                self.metrics.error_count += 1
                
    async def _check_backpressure(self):
        """Check if backpressure should be applied"""
        if len(self.buffer) >= self.config.backpressure_threshold:
            self.metrics.backpressure_events += 1
            logger.warning("Backpressure threshold reached, pausing consumption")
            await asyncio.sleep(0.1)
            
    def run(self):
        """Run the transformer"""
        logger.info("Starting stream transformer")
        self.state = StreamState.RUNNING
        
        # This would be implemented with actual protocol clients
        # For now, just a placeholder structure
        try:
            asyncio.run(self._run_async())
        except KeyboardInterrupt:
            logger.info("Transformer interrupted")
            self.stop()
            
    async def _run_async(self):
        """Async run loop"""
        # Placeholder for actual implementation
        while self.state == StreamState.RUNNING:
            await asyncio.sleep(0.1)
            
    def stop(self):
        """Stop the transformer"""
        logger.info("Stopping transformer")
        self.state = StreamState.STOPPED
        
    def pause(self):
        """Pause processing"""
        self.state = StreamState.PAUSED
        
    def resume(self):
        """Resume processing"""
        self.state = StreamState.RUNNING

class DeadLetterQueue:
    """Manages failed messages"""
    
    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        self.messages: List[Dict[str, Any]] = []
        
    def add(self, message: Any, error: Exception, retry_count: int):
        """Add a failed message to the DLQ"""
        self.messages.append({
            "message": message,
            "error": str(error),
            "retry_count": retry_count,
            "timestamp": time.time()
        })
        
    def get_messages(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Retrieve messages from DLQ"""
        return self.messages[:limit]
        
    def clear(self):
        """Clear all messages from DLQ"""
        self.messages.clear()

class BackpressureController:
    """Controls backpressure in stream processing"""
    
    def __init__(self, threshold: int = 10000, window_size: int = 100):
        self.threshold = threshold
        self.window_size = window_size
        self.current_load = 0
        self.history: List[int] = []
        
    def record_load(self, load: int):
        """Record current load"""
        self.current_load = load
        self.history.append(load)
        if len(self.history) > self.window_size:
            self.history.pop(0)
            
    def should_apply_backpressure(self) -> bool:
        """Determine if backpressure should be applied"""
        if self.current_load >= self.threshold:
            return True
            
        # Check if load is trending upward
        if len(self.history) >= self.window_size:
            recent_avg = sum(self.history[-10:]) / 10
            older_avg = sum(self.history[:10]) / 10
            if recent_avg > older_avg * 1.5:
                return True
                
        return False
        
    def get_delay_ms(self) -> int:
        """Calculate backpressure delay in milliseconds"""
        if not self.should_apply_backpressure():
            return 0
            
        # Linear scaling based on load
        excess = self.current_load - self.threshold
        return min(int(excess / 100), 1000)
