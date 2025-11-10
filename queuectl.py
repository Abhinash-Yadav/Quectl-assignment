#!/usr/bin/env python3
"""
queuectl.py - Minimal job queue CLI and worker implementation using SQLite.
Usage examples:
    ./queuectl.py init
    ./queuectl.py enqueue '{"id":"job1","command":"echo Hello","max_retries":3}'
    ./queuectl.py worker start --count 2 --base 2
    ./queuectl.py status
    ./queuectl.py list --state pending
    ./queuectl.py dlq list
    ./queuectl.py dlq retry job1
    ./queuectl.py config set max_retries 4
"""

import argparse
import sqlite3
import json
import subprocess
import uuid
import os
import sys
import time
from datetime import datetime, timezone, timedelta
from multiprocessing import Process, Value
import signal

DB_PATH = os.environ.get("QUEUE_DB", "queue.db")
CONTROL_FILE = os.environ.get("QUEUE_CONTROL", "workers.control")
DEFAULT_BACKOFF_BASE = 2
DEFAULT_MAX_RETRIES = 3
WORKER_POLL_SECONDS = 1.0

# ---------- DB helpers ----------
def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)  # autocommit disabled; we will use BEGIN
    conn.execute("PRAGMA foreign_keys = ON")
    return conn

def init_db():
    conn = get_conn()
    cur = conn.cursor()
    cur.executescript("""
    BEGIN;
    CREATE TABLE IF NOT EXISTS config (
        key TEXT PRIMARY KEY,
        value TEXT
    );
    CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        command TEXT NOT NULL,
        state TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        last_error TEXT,
        next_run_at TEXT
    );
    COMMIT;
    """)
    # set defaults if not present
    cur.execute("INSERT OR IGNORE INTO config(key,value) VALUES(?,?)", ("backoff_base", str(DEFAULT_BACKOFF_BASE)))
    cur.execute("INSERT OR IGNORE INTO config(key,value) VALUES(?,?)", ("max_retries", str(DEFAULT_MAX_RETRIES)))
    conn.commit()
    conn.close()

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def parse_iso(s):
    return datetime.fromisoformat(s)

def get_config(key, default=None):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT value FROM config WHERE key=?", (key,))
    row = cur.fetchone()
    conn.close()
    if row:
        return row[0]
    return default

def set_config(key, value):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("INSERT OR REPLACE INTO config(key,value) VALUES(?,?)", (key, str(value)))
    conn.commit()
    conn.close()

# ---------- Job operations ----------
def enqueue_job(job_json):
    # job_json is a python dict (parsed)
    job = dict(job_json)  # copy
    job_id = job.get("id") or str(uuid.uuid4())
    command = job.get("command")
    if not command:
        raise ValueError("job must include 'command'")
    max_retries = int(job.get("max_retries", get_config("max_retries", DEFAULT_MAX_RETRIES)))
    now = now_iso()
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
    INSERT INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at, next_run_at)
    VALUES (?, ?, 'pending', 0, ?, ?, ?, ?)
    """, (job_id, command, max_retries, now, now, now))
    conn.commit()
    conn.close()
    print(f"Enqueued job {job_id}")
    return job_id

def job_summary():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
    rows = cur.fetchall()
    conn.close()
    out = {r[0]: r[1] for r in rows}
    return out

def list_jobs(state=None):
    conn = get_conn()
    cur = conn.cursor()
    if state:
        cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,next_run_at,last_error FROM jobs WHERE state=?", (state,))
    else:
        cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,next_run_at,last_error FROM jobs")
    rows = cur.fetchall()
    conn.close()
    jobs = []
    for r in rows:
        jobs.append({
            "id": r[0],
            "command": r[1],
            "state": r[2],
            "attempts": r[3],
            "max_retries": r[4],
            "created_at": r[5],
            "updated_at": r[6],
            "next_run_at": r[7],
            "last_error": r[8],
        })
    return jobs

# ---------- Worker logic ----------
def pick_and_mark_job(conn, backoff_base):
    """
    Atomically pick one eligible job and mark it as processing.
    Returns job dict or None.
    """
    cur = conn.cursor()
    # We'll try to pick jobs that are pending or failed but next_run_at <= now
    now = datetime.now(timezone.utc).isoformat()
    try:
        # Start immediate transaction to acquire write lock (atomic)
        cur.execute("BEGIN IMMEDIATE")
        # Select a job id that is ready
        cur.execute("""
            SELECT id, command, attempts, max_retries, next_run_at
            FROM jobs
            WHERE (state='pending' OR state='failed') AND (next_run_at IS NULL OR next_run_at <= ?)
            ORDER BY created_at ASC
            LIMIT 1
        """, (now,))
        row = cur.fetchone()
        if not row:
            conn.rollback()
            return None
        job_id, command, attempts, max_retries, next_run_at = row
        new_attempts = attempts + 1
        updated_at = datetime.now(timezone.utc).isoformat()
        # Try to update from pending/failed to processing only if still pending/failed (avoid races)
        cur.execute("""
            UPDATE jobs
            SET state='processing', attempts=?, updated_at=?
            WHERE id=? AND (state='pending' OR state='failed')
        """, (new_attempts, updated_at, job_id))
        if cur.rowcount != 1:
            conn.rollback()
            return None
        # Commit and return job info
        conn.commit()
        return {
            "id": job_id,
            "command": command,
            "attempts": new_attempts,
            "max_retries": max_retries
        }
    except sqlite3.OperationalError as e:
        try:
            conn.rollback()
        except:
            pass
        return None

def update_job_on_success(conn, job_id):
    cur = conn.cursor()
    now = now_iso()
    cur.execute("UPDATE jobs SET state='completed', updated_at=?, last_error=NULL WHERE id=?", (now, job_id))
    conn.commit()

def update_job_on_failure(conn, job_id, attempts, max_retries, last_err, backoff_base):
    cur = conn.cursor()
    now = now_iso()
    if attempts < max_retries:
        # schedule next run
        try:
            delay_seconds = (int(backoff_base) ** int(attempts))
        except Exception:
            delay_seconds = 2 ** int(attempts)
        next_run = (datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)).isoformat()
        cur.execute("""
            UPDATE jobs
            SET state='failed', updated_at=?, last_error=?, next_run_at=?
            WHERE id=?
        """, (now, last_err[:1024], next_run, job_id))
    else:
        # move to dead
        cur.execute("""
            UPDATE jobs
            SET state='dead', updated_at=?, last_error=?, next_run_at=NULL
            WHERE id=?
        """, (now, last_err[:1024], job_id))
    conn.commit()

def run_command(command, timeout=None):
    try:
        # shell=True to allow command strings like "echo hi" or "sleep 2"
        res = subprocess.run(command, shell=True, capture_output=True, timeout=timeout, text=True)
        return res.returncode, res.stdout, res.stderr
    except subprocess.TimeoutExpired as e:
        return 124, "", f"timeout: {str(e)}"
    except Exception as e:
        return 1, "", f"exception: {str(e)}"

def worker_loop(worker_id, backoff_base, shutdown_flag):
    conn = get_conn()
    print(f"[worker {worker_id}] started")
    try:
        while not shutdown_flag.value:
            # check control file for stop signal
            if check_control_stop():
                print(f"[worker {worker_id}] stop requested via control file.")
                break
            job = pick_and_mark_job(conn, backoff_base)
            if not job:
                time.sleep(WORKER_POLL_SECONDS)
                continue
            job_id = job["id"]
            cmd = job["command"]
            attempts = job["attempts"]
            max_retries = job["max_retries"]
            print(f"[worker {worker_id}] picked job {job_id} (attempt {attempts}/{max_retries}): {cmd}")
            # Execute
            rc, out, err = run_command(cmd)
            if rc == 0:
                print(f"[worker {worker_id}] job {job_id} succeeded")
                update_job_on_success(conn, job_id)
            else:
                last_err = f"rc={rc}; stderr={err.strip()}; stdout={out.strip()}"
                print(f"[worker {worker_id}] job {job_id} failed: {last_err}")
                update_job_on_failure(conn, job_id, attempts, max_retries, last_err, backoff_base)
            # loop continues
    finally:
        conn.close()
        print(f"[worker {worker_id}] exiting")

# ---------- Control file ----------
def write_control(cmd):
    with open(CONTROL_FILE, "w") as f:
        f.write(cmd)

def read_control():
    if not os.path.exists(CONTROL_FILE):
        return ""
    with open(CONTROL_FILE, "r") as f:
        return f.read().strip()

def check_control_stop():
    return read_control().strip().lower() == "stop"

# ---------- CLI handlers ----------
def cmd_init(args):
    init_db()
    print("DB initialized at", DB_PATH)

def cmd_enqueue(args):
    try:
        job_json = json.loads(args.payload)
    except json.JSONDecodeError:
        print("Invalid JSON payload")
        sys.exit(2)
    jid = enqueue_job(job_json)
    print(jid)

def cmd_status(args):
    s = job_summary()
    print("Job summary:")
    for k in ["pending","processing","completed","failed","dead"]:
        print(f"  {k}: {s.get(k,0)}")
    # workers presence via CONTROL_FILE
    ctrl = read_control()
    print("Worker control:", ctrl or "(none)")

def cmd_list(args):
    jobs = list_jobs(state=args.state)
    print(json.dumps(jobs, indent=2))

def cmd_dlq_list(args):
    jobs = list_jobs(state="dead")
    print(json.dumps(jobs, indent=2))

def cmd_dlq_retry(args):
    job_id = args.job_id
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT state, attempts, max_retries FROM jobs WHERE id=?", (job_id,))
    r = cur.fetchone()
    if not r:
        print("Job not found:", job_id)
        return
    state, attempts, max_retries = r
    if state != "dead":
        print("Job is not in DLQ (dead). Current state:", state)
        return
    # reset attempts and set state to pending
    now = now_iso()
    cur.execute("UPDATE jobs SET state='pending', attempts=0, updated_at=?, last_error=NULL, next_run_at=? WHERE id=?", (now, now, job_id))
    conn.commit()
    conn.close()
    print("DLQ job retried:", job_id)

def cmd_config_set(args):
    set_config(args.key, args.value)
    print(f"Set config {args.key}={args.value}")

def cmd_worker_start(args):
    count = int(args.count or 1)
    base = int(get_config("backoff_base", DEFAULT_BACKOFF_BASE))
    if args.base:
        base = int(args.base)
        set_config("backoff_base", str(base))
    # clear control file (indicates run)
    write_control("run")
    procs = []
    shutdown_flag = Value('b', False)
    try:
        for i in range(count):
            p = Process(target=worker_process_entry, args=(i+1, base))
            p.start()
            procs.append(p)
        print(f"Started {count} workers (PIDs: {[p.pid for p in procs]})")
        print("Press Ctrl+C to stop workers (or run 'queuectl worker stop')")
        # wait until all processes finish
        while any(p.is_alive() for p in procs):
            time.sleep(1)
    except KeyboardInterrupt:
        print("Keyboard interrupt, requesting workers stop")
        write_control("stop")
        for p in procs:
            p.join(timeout=10)
    finally:
        write_control("")  # clear after exit
        for p in procs:
            if p.is_alive():
                p.terminate()
        print("Workers stopped")

def worker_process_entry(worker_id, backoff_base):
    # Create own conn and run loop
    # We use a shared shutdown flag via control file only for inter-process stop signaling
    flag = Value('b', False)  # not shared across processes here, but we check control file
    # SIGTERM handling: set flag True
    def _term(signum, frame):
        print(f"[worker {worker_id}] got signal {signum}, will exit after current job")
        flag.value = True
    signal.signal(signal.SIGTERM, _term)
    worker_loop(worker_id, backoff_base, flag)

def cmd_worker_stop(args):
    write_control("stop")
    print("Signaled workers to stop (write 'stop' to control file).")

def build_parser():
    p = argparse.ArgumentParser(prog="queuectl", description="QueueCTL - minimal job queue")
    sub = p.add_subparsers(dest="cmd")

    sub_init = sub.add_parser("init")
    sub_init.set_defaults(func=cmd_init)

    sub_enqueue = sub.add_parser("enqueue")
    sub_enqueue.add_argument("payload", help='Job JSON payload string')
    sub_enqueue.set_defaults(func=cmd_enqueue)

    sub_status = sub.add_parser("status")
    sub_status.set_defaults(func=cmd_status)

    sub_list = sub.add_parser("list")
    sub_list.add_argument("--state", choices=["pending","processing","completed","failed","dead"], help="filter by state")
    sub_list.set_defaults(func=cmd_list)

    w = sub.add_parser("worker")
    wsub = w.add_subparsers(dest="worker_cmd")
    wstart = wsub.add_parser("start")
    wstart.add_argument("--count", help="number of worker processes", default=1)
    wstart.add_argument("--base", help="backoff base (overrides config)", default=None)
    wstart.set_defaults(func=cmd_worker_start)
    wstop = wsub.add_parser("stop")
    wstop.set_defaults(func=cmd_worker_stop)

    dlq = sub.add_parser("dlq")
    dlq_sub = dlq.add_subparsers(dest="dlq_cmd")
    dlq_list = dlq_sub.add_parser("list")
    dlq_list.set_defaults(func=cmd_dlq_list)
    dlq_retry = dlq_sub.add_parser("retry")
    dlq_retry.add_argument("job_id")
    dlq_retry.set_defaults(func=cmd_dlq_retry)

    cfg = sub.add_parser("config")
    cfg_sub = cfg.add_subparsers(dest="config_cmd")
    cfg_set = cfg_sub.add_parser("set")
    cfg_set.add_argument("key")
    cfg_set.add_argument("value")
    cfg_set.set_defaults(func=cmd_config_set)

    return p

def main():
    p = build_parser()
    args = p.parse_args()
    if not getattr(args, "func", None):
        p.print_help()
        sys.exit(1)
    args.func(args)

if __name__ == "__main__":
    main()
