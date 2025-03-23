"""
Workflow orchestration for complex stream processing
"""
import time
import logging
from typing import Any, Callable, Dict, List, Optional, Set
from dataclasses import dataclass, field
from enum import Enum
import threading

logger = logging.getLogger(__name__)

class TaskStatus(Enum):
    """Task execution status"""
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"

@dataclass
class Task:
    """Workflow task"""
    id: str
    name: str
    func: Callable
    dependencies: List[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDING
    result: Any = None
    error: Optional[Exception] = None
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    retry_count: int = 0
    max_retries: int = 3
    
    def execute(self, context: Dict[str, Any]) -> Any:
        """Execute task"""
        self.status = TaskStatus.RUNNING
        self.start_time = time.time()
        
        try:
            self.result = self.func(context)
            self.status = TaskStatus.COMPLETED
            return self.result
        except Exception as e:
            self.error = e
            self.status = TaskStatus.FAILED
            raise
        finally:
            self.end_time = time.time()
            
    def duration(self) -> float:
        """Get task duration"""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return 0.0

class Workflow:
    """Workflow definition and execution"""
    
    def __init__(self, name: str):
        self.name = name
        self.tasks: Dict[str, Task] = {}
        self.execution_order: List[str] = []
        
    def add_task(self, task: Task):
        """Add task to workflow"""
        self.tasks[task.id] = task
        self._compute_execution_order()
        
    def _compute_execution_order(self):
        """Compute task execution order using topological sort"""
        visited = set()
        temp_visited = set()
        order = []
        
        def visit(task_id: str):
            if task_id in temp_visited:
                raise ValueError(f"Circular dependency detected: {task_id}")
            if task_id in visited:
                return
                
            temp_visited.add(task_id)
            
            task = self.tasks[task_id]
            for dep_id in task.dependencies:
                if dep_id in self.tasks:
                    visit(dep_id)
                    
            temp_visited.remove(task_id)
            visited.add(task_id)
            order.append(task_id)
            
        for task_id in self.tasks.keys():
            if task_id not in visited:
                visit(task_id)
                
        self.execution_order = order
        
    def execute(self, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Execute workflow"""
        if context is None:
            context = {}
            
        results = {}
        
        for task_id in self.execution_order:
            task = self.tasks[task_id]
            
            can_execute = all(
                self.tasks[dep_id].status == TaskStatus.COMPLETED
                for dep_id in task.dependencies
                if dep_id in self.tasks
            )
            
            if not can_execute:
                task.status = TaskStatus.SKIPPED
                logger.warning(f"Skipping task {task_id} due to failed dependencies")
                continue
                
            logger.info(f"Executing task: {task.name}")
            
            try:
                result = task.execute(context)
                results[task_id] = result
                context[f"task_{task_id}_result"] = result
            except Exception as e:
                logger.error(f"Task {task_id} failed: {e}")
                
                if task.retry_count < task.max_retries:
                    task.retry_count += 1
                    task.status = TaskStatus.PENDING
                    logger.info(f"Retrying task {task_id} (attempt {task.retry_count})")
                else:
                    raise
                    
        return results
        
    def get_status(self) -> Dict[str, Any]:
        """Get workflow execution status"""
        status_counts = {status: 0 for status in TaskStatus}
        
        for task in self.tasks.values():
            status_counts[task.status] += 1
            
        return {
            "name": self.name,
            "total_tasks": len(self.tasks),
            "status_counts": {k.value: v for k, v in status_counts.items()},
            "tasks": {
                task_id: {
                    "name": task.name,
                    "status": task.status.value,
                    "duration": task.duration()
                }
                for task_id, task in self.tasks.items()
            }
        }

class ParallelWorkflow(Workflow):
    """Workflow with parallel task execution"""
    
    def execute(self, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Execute workflow with parallel tasks"""
        if context is None:
            context = {}
            
        results = {}
        completed = set()
        
        while len(completed) < len(self.tasks):
            ready_tasks = []
            
            for task_id, task in self.tasks.items():
                if task_id in completed or task.status != TaskStatus.PENDING:
                    continue
                    
                deps_completed = all(
                    dep_id in completed for dep_id in task.dependencies
                )
                
                if deps_completed:
                    ready_tasks.append(task_id)
                    
            if not ready_tasks:
                break
                
            threads = []
            for task_id in ready_tasks:
                task = self.tasks[task_id]
                thread = threading.Thread(
                    target=self._execute_task,
                    args=(task, context, results)
                )
                threads.append(thread)
                thread.start()
                
            for thread in threads:
                thread.join()
                
            for task_id in ready_tasks:
                if self.tasks[task_id].status == TaskStatus.COMPLETED:
                    completed.add(task_id)
                    
        return results
        
    def _execute_task(self, task: Task, context: Dict[str, Any], 
                     results: Dict[str, Any]):
        """Execute single task"""
        try:
            result = task.execute(context)
            results[task.id] = result
        except Exception as e:
            logger.error(f"Task {task.id} failed: {e}")

class ConditionalWorkflow(Workflow):
    """Workflow with conditional task execution"""
    
    def __init__(self, name: str):
        super().__init__(name)
        self.conditions: Dict[str, Callable] = {}
        
    def add_condition(self, task_id: str, condition: Callable):
        """Add condition for task execution"""
        self.conditions[task_id] = condition
        
    def execute(self, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Execute workflow with conditions"""
        if context is None:
            context = {}
            
        results = {}
        
        for task_id in self.execution_order:
            task = self.tasks[task_id]
            
            if task_id in self.conditions:
                should_execute = self.conditions[task_id](context)
                if not should_execute:
                    task.status = TaskStatus.SKIPPED
                    logger.info(f"Skipping task {task_id} due to condition")
                    continue
                    
            can_execute = all(
                self.tasks[dep_id].status == TaskStatus.COMPLETED
                for dep_id in task.dependencies
                if dep_id in self.tasks
            )
            
            if not can_execute:
                task.status = TaskStatus.SKIPPED
                continue
                
            try:
                result = task.execute(context)
                results[task_id] = result
                context[f"task_{task_id}_result"] = result
            except Exception as e:
                logger.error(f"Task {task_id} failed: {e}")
                raise
                
        return results

class WorkflowScheduler:
    """Schedules workflow execution"""
    
    def __init__(self):
        self.workflows: Dict[str, Workflow] = {}
        self.schedules: Dict[str, Dict[str, Any]] = {}
        
    def register_workflow(self, workflow: Workflow):
        """Register workflow"""
        self.workflows[workflow.name] = workflow
        
    def schedule(self, workflow_name: str, interval_seconds: int, 
                context: Optional[Dict[str, Any]] = None):
        """Schedule workflow execution"""
        self.schedules[workflow_name] = {
            "interval": interval_seconds,
            "context": context or {},
            "last_run": 0
        }
        
    def run_scheduled(self):
        """Run scheduled workflows"""
        current_time = time.time()
        
        for workflow_name, schedule in self.schedules.items():
            if current_time - schedule["last_run"] >= schedule["interval"]:
                workflow = self.workflows[workflow_name]
                logger.info(f"Running scheduled workflow: {workflow_name}")
                
                try:
                    workflow.execute(schedule["context"])
                    schedule["last_run"] = current_time
                except Exception as e:
                    logger.error(f"Scheduled workflow failed: {e}")

class WorkflowBuilder:
    """Builder for creating workflows"""
    
    def __init__(self, name: str):
        self.workflow = Workflow(name)
        
    def add_task(self, task_id: str, name: str, func: Callable, 
                dependencies: Optional[List[str]] = None) -> 'WorkflowBuilder':
        """Add task to workflow"""
        task = Task(
            id=task_id,
            name=name,
            func=func,
            dependencies=dependencies or []
        )
        self.workflow.add_task(task)
        return self
        
    def build(self) -> Workflow:
        """Build workflow"""
        return self.workflow

class WorkflowMonitor:
    """Monitors workflow execution"""
    
    def __init__(self):
        self.execution_history: List[Dict[str, Any]] = []
        
    def record_execution(self, workflow: Workflow):
        """Record workflow execution"""
        self.execution_history.append({
            "workflow_name": workflow.name,
            "timestamp": time.time(),
            "status": workflow.get_status()
        })
        
    def get_execution_stats(self, workflow_name: str) -> Dict[str, Any]:
        """Get execution statistics"""
        executions = [
            e for e in self.execution_history
            if e["workflow_name"] == workflow_name
        ]
        
        if not executions:
            return {"error": "No executions found"}
            
        total_executions = len(executions)
        successful = sum(
            1 for e in executions
            if e["status"]["status_counts"]["completed"] == e["status"]["total_tasks"]
        )
        
        return {
            "total_executions": total_executions,
            "successful": successful,
            "failed": total_executions - successful,
            "success_rate": successful / total_executions if total_executions > 0 else 0
        }

class WorkflowTemplate:
    """Template for creating workflows"""
    
    def __init__(self, name: str):
        self.name = name
        self.task_templates: List[Dict[str, Any]] = []
        
    def add_task_template(self, task_id: str, name: str, 
                         dependencies: Optional[List[str]] = None):
        """Add task template"""
        self.task_templates.append({
            "id": task_id,
            "name": name,
            "dependencies": dependencies or []
        })
        
    def instantiate(self, task_functions: Dict[str, Callable]) -> Workflow:
        """Create workflow from template"""
        workflow = Workflow(self.name)
        
        for template in self.task_templates:
            if template["id"] in task_functions:
                task = Task(
                    id=template["id"],
                    name=template["name"],
                    func=task_functions[template["id"]],
                    dependencies=template["dependencies"]
                )
                workflow.add_task(task)
                
        return workflow
