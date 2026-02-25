#!/usr/bin/env python3
"""
Multi-Task Configuration Parser & Batch Executor
Budget: $12 USDC | Deadline: March 4, 2026
"""

import argparse
import json
import logging
import os
import signal
import sys
import time
import yaml
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class TaskResult:
    """Result of a single task execution."""
    task_id: str
    success: bool
    stdout: str = ""
    stderr: str = ""
    exit_code: int = -1
    duration_ms: int = 0
    error: Optional[str] = None


@dataclass
class TaskConfig:
    """Configuration for a single task."""
    id: str
    command: str
    timeout: int = 60
    retry_count: int = 0
    retry_delay: float = 1.0
    dependencies: List[str] = field(default_factory=list)


class TaskExecutor:
    """Executes tasks with retry logic and timeout enforcement."""
    
    def __init__(self, max_parallelism: int = 4):
        self.max_parallelism = max_parallelism
        self.results: Dict[str, TaskResult] = {}
        self._shutdown = False
    
    def _retry_with_backoff(self, func, max_retries: int, delay: float):
        """Exponential backoff retry logic."""
        for attempt in range(max_retries + 1):
            try:
                return func()
            except Exception as e:
                if attempt == max_retries:
                    raise
                wait_time = delay * (2 ** attempt)
                logger.warning(f"Retry {attempt + 1}/{max_retries} after {wait_time}s: {e}")
                time.sleep(wait_time)
    
    def execute_task(self, task: TaskConfig) -> TaskResult:
        """Execute a single task with timeout and retry."""
        start_time = time.time()
        
        # Check dependencies
        for dep_id in task.dependencies:
            if dep_id in self.results and not self.results[dep_id].success:
                return TaskResult(
                    task_id=task.id,
                    success=False,
                    error=f"Dependency {dep_id} failed",
                    duration_ms=int((time.time() - start_time) * 1000)
                )
        
        def run_command():
            import subprocess
            result = subprocess.run(
                task.command,
                shell=True,
                capture_output=True,
                timeout=task.timeout,
                text=True
            )
            return result
        
        try:
            result = self._retry_with_backoff(
                run_command,
                task.retry_count,
                task.retry_delay
            )
            
            return TaskResult(
                task_id=task.id,
                success=result.returncode == 0,
                stdout=result.stdout,
                stderr=result.stderr,
                exit_code=result.returncode,
                duration_ms=int((time.time() - start_time) * 1000)
            )
        except subprocess.TimeoutExpired:
            return TaskResult(
                task_id=task.id,
                success=False,
                error=f"Task timed out after {task.timeout}s",
                duration_ms=int((time.time() - start_time) * 1000)
            )
        except Exception as e:
            return TaskResult(
                task_id=task.id,
                success=False,
                error=str(e),
                duration_ms=int((time.time() - start_time) * 1000)
            )
    
    def execute_dag(self, tasks: List[TaskConfig]) -> List[TaskResult]:
        """Execute tasks respecting DAG dependencies."""
        # Topological sort for dependency ordering
        executed = set()
        results = []
        
        while len(executed) < len(tasks):
            made_progress = False
            
            for task in tasks:
                if task.id in executed:
                    continue
                
                # Check if all dependencies are met
                deps_met = all(dep_id in executed for dep_id in task.dependencies)
                
                if deps_met:
                    logger.info(f"Executing task: {task.id}")
                    result = self.execute_task(task)
                    self.results[task.id] = result
                    results.append(result)
                    executed.add(task.id)
                    made_progress = True
            
            if not made_progress:
                # Circular dependency or missing dependency
                remaining = [t.id for t in tasks if t.id not in executed]
                logger.error(f"Cannot resolve dependencies for: {remaining}")
                break
        
        return results


def load_config(config_path: str) -> List[TaskConfig]:
    """Load task configuration from YAML or JSON file."""
    path = Path(config_path)
    
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")
    
    with open(path, 'r') as f:
        if path.suffix in ['.yaml', '.yml']:
            data = yaml.safe_load(f)
        elif path.suffix == '.json':
            data = json.load(f)
        else:
            raise ValueError(f"Unsupported config format: {path.suffix}")
    
    tasks = []
    global_settings = data.get('settings', {})
    max_parallelism = global_settings.get('max_parallelism', 4)
    
    for task_data in data.get('tasks', []):
        task = TaskConfig(
            id=task_data['id'],
            command=task_data['command'],
            timeout=task_data.get('timeout', 60),
            retry_count=task_data.get('retry_count', 0),
            retry_delay=task_data.get('retry_delay', 1.0),
            dependencies=task_data.get('dependencies', [])
        )
        tasks.append(task)
    
    return tasks, max_parallelism


def main():
    parser = argparse.ArgumentParser(
        description='Multi-Task Configuration Parser & Batch Executor'
    )
    parser.add_argument(
        'config',
        help='Path to YAML or JSON configuration file'
    )
    parser.add_argument(
        '-o', '--output',
        default='results.json',
        help='Output file for results (default: results.json)'
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Setup signal handlers for graceful shutdown
    def signal_handler(signum, frame):
        logger.info("Received signal, shutting down gracefully...")
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Load configuration
    try:
        tasks, max_parallelism = load_config(args.config)
        logger.info(f"Loaded {len(tasks)} tasks, max parallelism: {max_parallelism}")
    except Exception as e:
        logger.error(f"Failed to load config: {e}")
        sys.exit(1)
    
    # Execute tasks
    executor = TaskExecutor(max_parallelism=max_parallelism)
    results = executor.execute_dag(tasks)
    
    # Write results
    output_data = {
        'summary': {
            'total': len(results),
            'success': sum(1 for r in results if r.success),
            'failed': sum(1 for r in results if not r.success)
        },
        'tasks': [
            {
                'id': r.task_id,
                'success': r.success,
                'exit_code': r.exit_code,
                'stdout': r.stdout,
                'stderr': r.stderr,
                'duration_ms': r.duration_ms,
                'error': r.error
            }
            for r in results
        ]
    }
    
    with open(args.output, 'w') as f:
        json.dump(output_data, f, indent=2)
    
    logger.info(f"Results written to {args.output}")
    logger.info(f"Summary: {output_data['summary']}")
    
    # Exit with error if any task failed
    if output_data['summary']['failed'] > 0:
        sys.exit(1)


if __name__ == '__main__':
    main()
