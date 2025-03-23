"""
Testing utilities for stream processing
"""
import time
import logging
from typing import Any, Dict, List, Optional, Callable
from dataclasses import dataclass
from collections import defaultdict

logger = logging.getLogger(__name__)

@dataclass
class TestMessage:
    """Test message for stream testing"""
    id: str
    payload: Any
    timestamp: float
    metadata: Dict[str, Any]
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "payload": self.payload,
            "timestamp": self.timestamp,
            "metadata": self.metadata
        }

class MessageGenerator:
    """Generates test messages for stream testing"""
    
    def __init__(self, seed: Optional[int] = None):
        import random
        if seed:
            random.seed(seed)
        self.random = random
        self.message_count = 0
        
    def generate_message(self, payload_type: str = "json") -> TestMessage:
        """Generate a single test message"""
        self.message_count += 1
        
        if payload_type == "json":
            payload = {
                "user_id": self.random.randint(1000, 9999),
                "action": self.random.choice(["view", "click", "purchase", "search"]),
                "value": self.random.uniform(0, 1000),
                "tags": [self.random.choice(["tag1", "tag2", "tag3"]) for _ in range(self.random.randint(1, 3))]
            }
        elif payload_type == "string":
            payload = f"test_message_{self.message_count}"
        else:
            payload = {"data": f"message_{self.message_count}"}
            
        return TestMessage(
            id=f"msg_{self.message_count}",
            payload=payload,
            timestamp=time.time(),
            metadata={"source": "test_generator", "type": payload_type}
        )
        
    def generate_batch(self, count: int, payload_type: str = "json") -> List[TestMessage]:
        """Generate batch of test messages"""
        return [self.generate_message(payload_type) for _ in range(count)]
        
    def generate_stream(self, rate: float, duration: float, payload_type: str = "json"):
        """Generate stream of messages at specified rate"""
        interval = 1.0 / rate
        end_time = time.time() + duration
        
        while time.time() < end_time:
            yield self.generate_message(payload_type)
            time.sleep(interval)

class StreamTester:
    """Tests stream processing pipelines"""
    
    def __init__(self):
        self.results: Dict[str, Any] = {}
        self.generator = MessageGenerator()
        
    def test_throughput(self, stream_func: Callable, message_count: int = 1000) -> Dict[str, Any]:
        """Test throughput of stream processing"""
        messages = self.generator.generate_batch(message_count)
        
        start_time = time.time()
        processed = 0
        
        for msg in messages:
            try:
                stream_func(msg)
                processed += 1
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                
        duration = time.time() - start_time
        
        return {
            "total_messages": message_count,
            "processed": processed,
            "failed": message_count - processed,
            "duration_seconds": duration,
            "throughput_msg_per_sec": processed / duration if duration > 0 else 0
        }
        
    def test_latency(self, stream_func: Callable, sample_size: int = 100) -> Dict[str, Any]:
        """Test latency of stream processing"""
        latencies = []
        
        for _ in range(sample_size):
            msg = self.generator.generate_message()
            start = time.time()
            
            try:
                stream_func(msg)
                latency = (time.time() - start) * 1000  # Convert to ms
                latencies.append(latency)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                
        if not latencies:
            return {"error": "No successful messages processed"}
            
        latencies.sort()
        
        return {
            "sample_size": len(latencies),
            "avg_latency_ms": sum(latencies) / len(latencies),
            "min_latency_ms": min(latencies),
            "max_latency_ms": max(latencies),
            "p50_latency_ms": latencies[len(latencies) // 2],
            "p95_latency_ms": latencies[int(len(latencies) * 0.95)],
            "p99_latency_ms": latencies[int(len(latencies) * 0.99)]
        }
        
    def test_error_handling(self, stream_func: Callable, error_rate: float = 0.1, 
                           sample_size: int = 100) -> Dict[str, Any]:
        """Test error handling in stream processing"""
        import random
        
        success_count = 0
        error_count = 0
        
        for _ in range(sample_size):
            msg = self.generator.generate_message()
            
            # Inject errors randomly
            if random.random() < error_rate:
                msg.payload = None  # Invalid payload
                
            try:
                stream_func(msg)
                success_count += 1
            except Exception:
                error_count += 1
                
        return {
            "sample_size": sample_size,
            "success_count": success_count,
            "error_count": error_count,
            "error_rate": error_count / sample_size if sample_size > 0 else 0
        }

class LoadTester:
    """Load testing for stream processing"""
    
    def __init__(self):
        self.generator = MessageGenerator()
        self.metrics = defaultdict(list)
        
    def run_load_test(self, stream_func: Callable, duration_seconds: int = 60,
                     target_rate: float = 100.0) -> Dict[str, Any]:
        """Run load test with specified rate"""
        start_time = time.time()
        end_time = start_time + duration_seconds
        
        message_count = 0
        error_count = 0
        latencies = []
        
        interval = 1.0 / target_rate
        
        while time.time() < end_time:
            msg = self.generator.generate_message()
            msg_start = time.time()
            
            try:
                stream_func(msg)
                latency = (time.time() - msg_start) * 1000
                latencies.append(latency)
                message_count += 1
            except Exception as e:
                error_count += 1
                logger.error(f"Error in load test: {e}")
                
            # Rate limiting
            elapsed = time.time() - msg_start
            if elapsed < interval:
                time.sleep(interval - elapsed)
                
        actual_duration = time.time() - start_time
        
        return {
            "duration_seconds": actual_duration,
            "target_rate": target_rate,
            "actual_rate": message_count / actual_duration,
            "total_messages": message_count,
            "error_count": error_count,
            "error_rate": error_count / (message_count + error_count) if (message_count + error_count) > 0 else 0,
            "avg_latency_ms": sum(latencies) / len(latencies) if latencies else 0,
            "max_latency_ms": max(latencies) if latencies else 0
        }
        
    def run_stress_test(self, stream_func: Callable, initial_rate: float = 10.0,
                       max_rate: float = 1000.0, step_duration: int = 30) -> Dict[str, Any]:
        """Run stress test with increasing load"""
        results = []
        current_rate = initial_rate
        
        while current_rate <= max_rate:
            logger.info(f"Testing at rate: {current_rate} msg/s")
            
            result = self.run_load_test(stream_func, step_duration, current_rate)
            result["target_rate"] = current_rate
            results.append(result)
            
            # Check if system is breaking
            if result["error_rate"] > 0.1:  # 10% error rate
                logger.warning(f"High error rate at {current_rate} msg/s, stopping stress test")
                break
                
            current_rate *= 2  # Double the rate each step
            
        return {
            "results": results,
            "max_stable_rate": results[-1]["target_rate"] if results else 0
        }

class MockStreamClient:
    """Mock stream client for testing"""
    
    def __init__(self, latency_ms: float = 1.0, error_rate: float = 0.0):
        self.latency_ms = latency_ms
        self.error_rate = error_rate
        self.messages_sent = []
        self.messages_received = []
        
    def send_message(self, message: Any):
        """Mock send message"""
        import random
        
        time.sleep(self.latency_ms / 1000.0)
        
        if random.random() < self.error_rate:
            raise Exception("Mock send error")
            
        self.messages_sent.append(message)
        
    def receive_message(self) -> Optional[Any]:
        """Mock receive message"""
        import random
        
        time.sleep(self.latency_ms / 1000.0)
        
        if random.random() < self.error_rate:
            raise Exception("Mock receive error")
            
        if self.messages_received:
            return self.messages_received.pop(0)
        return None
        
    def add_received_message(self, message: Any):
        """Add message to receive queue"""
        self.messages_received.append(message)

class TestReporter:
    """Generates test reports"""
    
    def __init__(self):
        self.test_results = []
        
    def add_result(self, test_name: str, result: Dict[str, Any]):
        """Add test result"""
        self.test_results.append({
            "test_name": test_name,
            "timestamp": time.time(),
            "result": result
        })
        
    def generate_report(self) -> str:
        """Generate text report"""
        report = ["Stream Processing Test Report", "=" * 50, ""]
        
        for test in self.test_results:
            report.append(f"Test: {test['test_name']}")
            report.append(f"Time: {time.ctime(test['timestamp'])}")
            report.append("Results:")
            
            for key, value in test['result'].items():
                report.append(f"  {key}: {value}")
                
            report.append("")
            
        return "\n".join(report)
        
    def generate_json_report(self) -> str:
        """Generate JSON report"""
        import json
        return json.dumps(self.test_results, indent=2)
