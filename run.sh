#!/usr/bin/env bash
# Starts DataIQ. Usage:  bash run.sh
cd "$(dirname "$0")"
if [ ! -d venv ]; then
  python3 -m venv venv
  ./venv/bin/pip install -r requirements.txt
fi
fuser -k 8001/tcp >/dev/null 2>&1
echo "Open http://127.0.0.1:8001 in your browser (Ctrl+C to stop)"
./venv/bin/python -m uvicorn main:app --port 8001
