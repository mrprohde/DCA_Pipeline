#!/bin/bash
# startup.sh - Runs the two separate Hub services concurrently

echo "Starting DCA Processing Engine (Watchdog) in background..."
python main.py & 

echo "Starting API Ingestion Server (Uvicorn) in foreground..."
exec uvicorn app:app --host 0.0.0.0 --port 8000
