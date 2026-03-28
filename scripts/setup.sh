#!/bin/bash
# Setup script for Airflow demo project
# Author: Pablo Valverde — pablov.dev

set -e

echo "🚀 Setting up Apache Airflow demo..."

# Create required directories
mkdir -p data/output logs plugins

# Copy env file if not exists
if [ ! -f .env ]; then
    cp .env.example .env
    echo "📄 Created .env from .env.example"
fi

# Start services
echo "🐳 Starting Docker containers..."
docker-compose up -d

echo ""
echo "✅ Airflow is starting up!"
echo "   UI:       http://localhost:8080"
echo "   User:     admin"
echo "   Password: admin"
echo ""
echo "⏳ First startup may take 1-2 minutes for DB migration."
echo "   Run 'docker-compose logs -f' to monitor progress."
