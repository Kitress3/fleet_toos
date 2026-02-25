# Multi-Task Configuration Parser & Batch Executor

A Python utility that parses task configurations (YAML/JSON) and executes multiple independent tasks in parallel, with comprehensive logging and result aggregation.

## Features

- ✅ Parallel task execution with configurable `max_parallelism`
- ✅ Timeout enforcement + retry logic with exponential backoff
- ✅ Structured JSON output with all task results
- ✅ Capture stdout/stderr + exit codes per task
- ✅ Graceful SIGINT/SIGTERM shutdown
- ✅ Task dependency ordering (DAG)

## Installation

```bash
pip install -r requirements.txt
```

## Usage

```bash
python task_executor.py example/tasks.yaml -o results.json
```

### Command Line Options

- `config` - Path to YAML or JSON configuration file (required)
- `-o, --output` - Output file for results (default: results.json)
- `-v, --verbose` - Enable verbose logging

## Configuration Format

### YAML Example

```yaml
settings:
  max_parallelism: 4

tasks:
  - id: task-1
    command: echo "Hello"
    timeout: 10
    retry_count: 0
    dependencies: []

  - id: task-2
    command: sleep 1 && echo "Done"
    timeout: 15
    retry_count: 1
    retry_delay: 0.5
    dependencies: [task-1]
```

### Task Fields

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Unique task identifier |
| `command` | string | Shell command to execute |
| `timeout` | int | Timeout in seconds (default: 60) |
| `retry_count` | int | Number of retries on failure (default: 0) |
| `retry_delay` | float | Initial delay between retries in seconds (default: 1.0) |
| `dependencies` | list | List of task IDs that must complete first |

### Settings

| Field | Type | Description |
|-------|------|-------------|
| `max_parallelism` | int | Maximum number of parallel tasks (default: 4) |

## Output Format

```json
{
  "summary": {
    "total": 4,
    "success": 3,
    "failed": 1
  },
  "tasks": [
    {
      "id": "task-1",
      "success": true,
      "exit_code": 0,
      "stdout": "Hello from task 1\n",
      "stderr": "",
      "duration_ms": 12,
      "error": null
    }
  ]
}
```

## License

MIT
