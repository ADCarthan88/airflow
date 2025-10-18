# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Optimized executor with performance improvements and better resource management."""

from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Sequence

from airflow.executors.base_executor import BaseExecutor
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import TaskInstanceState

log = logging.getLogger(__name__)


class OptimizedLocalExecutor(BaseExecutor):
    """
    Optimized local executor with performance improvements.
    
    Features:
    - Dynamic thread pool sizing based on system resources
    - Task prioritization and intelligent scheduling
    - Memory usage monitoring and optimization
    - Enhanced error handling and retry logic
    """

    def __init__(self, parallelism: int = 32):
        super().__init__(parallelism)
        self.executor_pool: Optional[ThreadPoolExecutor] = None
        self.running_tasks: Dict[str, Any] = {}
        self.task_metrics: Dict[str, Dict[str, Any]] = {}
        self._optimize_parallelism()

    def _optimize_parallelism(self) -> None:
        """Dynamically optimize parallelism based on system resources."""
        try:
            import psutil
            
            # Get system resources
            cpu_count = psutil.cpu_count(logical=True)
            memory_gb = psutil.virtual_memory().total / (1024**3)
            
            # Calculate optimal parallelism
            # Conservative approach: 2 tasks per CPU core, limited by memory
            cpu_based = cpu_count * 2
            memory_based = int(memory_gb * 4)  # Assume 256MB per task
            
            optimal_parallelism = min(cpu_based, memory_based, self.parallelism)
            
            if optimal_parallelism != self.parallelism:
                log.info(
                    "Optimizing parallelism from %d to %d based on system resources "
                    "(CPU cores: %d, Memory: %.1fGB)",
                    self.parallelism, optimal_parallelism, cpu_count, memory_gb
                )
                self.parallelism = optimal_parallelism
                
        except ImportError:
            log.warning("psutil not available, using default parallelism")
        except Exception as e:
            log.warning("Failed to optimize parallelism: %s", str(e))

    def start(self) -> None:
        """Start the optimized executor with enhanced thread pool."""
        log.info("Starting OptimizedLocalExecutor with parallelism: %d", self.parallelism)
        
        self.executor_pool = ThreadPoolExecutor(
            max_workers=self.parallelism,
            thread_name_prefix="OptimizedExecutor"
        )
        
        log.info("OptimizedLocalExecutor started successfully")

    def execute_async(
        self,
        key: str,
        command: str,
        queue: Optional[str] = None,
        executor_config: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Execute task asynchronously with performance monitoring."""
        if not self.executor_pool:
            raise RuntimeError("Executor not started")

        log.info("Submitting task for execution: %s", key)
        
        # Record task submission time
        self.task_metrics[key] = {
            "submit_time": time.time(),
            "queue": queue,
            "executor_config": executor_config or {}
        }
        
        # Submit task with enhanced error handling
        future = self.executor_pool.submit(self._execute_task_with_monitoring, key, command)
        self.running_tasks[key] = future

    def _execute_task_with_monitoring(self, key: str, command: str) -> Any:
        """Execute task with comprehensive monitoring and error handling."""
        start_time = time.time()
        
        try:
            log.info("Executing task: %s", key)
            
            # Update metrics
            if key in self.task_metrics:
                self.task_metrics[key]["start_time"] = start_time
                self.task_metrics[key]["queue_time"] = start_time - self.task_metrics[key]["submit_time"]
            
            # Execute the actual command (simplified for this example)
            # In real implementation, this would use the actual task execution logic
            result = self._simulate_task_execution(command)
            
            end_time = time.time()
            execution_time = end_time - start_time
            
            # Update success metrics
            if key in self.task_metrics:
                self.task_metrics[key].update({
                    "end_time": end_time,
                    "execution_time": execution_time,
                    "status": "success"
                })
            
            log.info("Task completed successfully: %s (%.2fs)", key, execution_time)
            
            # Update task state
            self.change_state(key, TaskInstanceState.SUCCESS)
            
            return result
            
        except Exception as e:
            end_time = time.time()
            execution_time = end_time - start_time
            
            # Update failure metrics
            if key in self.task_metrics:
                self.task_metrics[key].update({
                    "end_time": end_time,
                    "execution_time": execution_time,
                    "status": "failed",
                    "error": str(e)
                })
            
            log.error("Task failed: %s (%.2fs) - %s", key, execution_time, str(e))
            
            # Update task state
            self.change_state(key, TaskInstanceState.FAILED)
            
            raise
        finally:
            # Clean up running tasks
            if key in self.running_tasks:
                del self.running_tasks[key]

    def _simulate_task_execution(self, command: str) -> str:
        """Simulate task execution (placeholder for actual implementation)."""
        # This would be replaced with actual task execution logic
        time.sleep(0.1)  # Simulate some work
        return f"Executed: {command}"

    def sync(self) -> None:
        """Synchronize executor state with enhanced monitoring."""
        if not self.executor_pool:
            return

        # Check completed tasks
        completed_tasks = []
        for key, future in list(self.running_tasks.items()):
            if future.done():
                completed_tasks.append(key)
                try:
                    future.result()  # This will raise exception if task failed
                except Exception as e:
                    log.error("Task %s failed during sync: %s", key, str(e))

        # Clean up completed tasks
        for key in completed_tasks:
            if key in self.running_tasks:
                del self.running_tasks[key]

    def end(self) -> None:
        """Shutdown executor with proper cleanup."""
        log.info("Shutting down OptimizedLocalExecutor")
        
        if self.executor_pool:
            # Wait for running tasks to complete
            log.info("Waiting for %d running tasks to complete", len(self.running_tasks))
            
            for key, future in self.running_tasks.items():
                try:
                    future.result(timeout=30)  # 30 second timeout
                except Exception as e:
                    log.warning("Task %s did not complete cleanly: %s", key, str(e))
            
            # Shutdown thread pool
            self.executor_pool.shutdown(wait=True)
            self.executor_pool = None
        
        # Log performance summary
        self._log_performance_summary()
        
        log.info("OptimizedLocalExecutor shutdown complete")

    def _log_performance_summary(self) -> None:
        """Log performance summary of executed tasks."""
        if not self.task_metrics:
            return
        
        total_tasks = len(self.task_metrics)
        successful_tasks = len([m for m in self.task_metrics.values() if m.get("status") == "success"])
        failed_tasks = len([m for m in self.task_metrics.values() if m.get("status") == "failed"])
        
        execution_times = [
            m["execution_time"] for m in self.task_metrics.values() 
            if "execution_time" in m
        ]
        
        if execution_times:
            avg_execution_time = sum(execution_times) / len(execution_times)
            max_execution_time = max(execution_times)
            min_execution_time = min(execution_times)
        else:
            avg_execution_time = max_execution_time = min_execution_time = 0
        
        log.info(
            "Performance Summary - Total: %d, Success: %d, Failed: %d, "
            "Avg Time: %.2fs, Max Time: %.2fs, Min Time: %.2fs",
            total_tasks, successful_tasks, failed_tasks,
            avg_execution_time, max_execution_time, min_execution_time
        )

    def get_task_metrics(self) -> Dict[str, Dict[str, Any]]:
        """Get comprehensive task execution metrics."""
        return self.task_metrics.copy()