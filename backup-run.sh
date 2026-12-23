#!/bin/bash
source venv/bin/activate

echo "🛠️ Starting Backup Admin API on :8081..."
uvicorn app.backup_scheduler_app:app --host 0.0.0.0 --port 8081 --reload --env-file .env