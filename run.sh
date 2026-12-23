#!/bin/bash
source venv/bin/activate

echo "🚀 Starting Main API on :8080..."
uvicorn app.main:app --host 0.0.0.0 --port 8080 --reload --env-file .env
