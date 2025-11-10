#!/usr/bin/env bash
set -e
PY=./queuectl.py

# init fresh DB
rm -f queue.db
$PY init

# enqueue a success job and a failing job
$PY enqueue '{"id":"ok1","command":"echo SUCCESS","max_retries":2}'
$PY enqueue '{"id":"fail1","command":"bash -c \"exit 2\"","max_retries":2}'

# start a worker in background
nohup $PY worker start --count 1 > worker.log 2>&1 &
W_PID=$!
echo "Worker started PID=$W_PID"
sleep 5

echo "Status after run:"
$PY status
echo "List all jobs:"
$PY list

# Wait to allow retries/backoff to happen
echo "Waiting 20s for retries/backoff..."
sleep 20

echo "DLQ:"
$PY dlq list

# stop worker
$PY worker stop
sleep 2
kill $W_PID || true
