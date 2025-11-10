QueueCTL - Backend Developer Internship Assignment

A CLI-based background job queue system that manages background jobs, handles retries with exponential backoff, and maintains a Dead Letter Queue (DLQ) for permanently failed jobs.

SETUP INSTRUCTIONS

1.Clone the repository:
git clone https://github.com/
<your-username>/queuectl.git
cd queuectl

2.Create a virtual environment and install dependencies:
python -m venv venv
source venv/bin/activate (for macOS/Linux)
venv\Scripts\activate (for Windows)
pip install -r requirements.txt

3.Run the CLI:
python queuectl.py --help

USAGE EXAMPLES

Enqueue a job:
queuectl enqueue '{"id":"job1","command":"echo Hello World"}'

Start workers:
queuectl worker start --count 2

Check system status:
queuectl status

List pending jobs:
queuectl list --state pending

View DLQ:
queuectl dlq list

Retry a DLQ job:
queuectl dlq retry job1

ARCHITECTURE OVERVIEW

Job Manager: Handles enqueueing, updating states, and persisting job data (JSON/SQLite).

Worker: Executes jobs concurrently using subprocesses and supports exponential backoff on failures.

DLQ: Stores permanently failed jobs after retry exhaustion.

CLI Interface: Provides commands for enqueueing, monitoring, configuration, and retry management.

Persistence: Jobs are stored persistently in a local file or SQLite database to survive restarts.

ASSUMPTIONS & TRADE-OFFS

Persistent storage implemented using JSON for simplicity.

Exponential backoff formula: delay = base ^ attempts.

Graceful shutdown ensures workers finish current jobs before stopping.

Job timeout, priority queue, and scheduling features are out of scope (optional bonus features).

TESTING INSTRUCTIONS

1.Run a basic job:
queuectl enqueue '{"id":"job1","command":"echo Test"}'
queuectl worker start --count 1
Expected: Job executes and moves to completed.

2.Simulate failure and retries:
queuectl enqueue '{"id":"job2","command":"invalidcmd"}'
queuectl worker start
Expected: Job retries with backoff, then moves to DLQ after max retries.

3.Verify persistence:
Stop the program and restart it.
Run queuectl status.
Expected: Job data remains intact after restart.
