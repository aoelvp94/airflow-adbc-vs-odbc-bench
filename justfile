# Local demo: Airflow 3.4.1 ADBC vs traditional hooks benchmark.
COMPOSE := env_var_or_default("COMPOSE", "docker compose")
REPEATS := env_var_or_default("BENCH_REPEATS", "5")
WARMUP := env_var_or_default("BENCH_WARMUP", "1")

# List recipes
default:
    @just --list

# Create .env from the example and generate local Fernet/JWT/API secrets
setup:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -f .env ]; then
      cp .env.example .env
      echo "Created .env from .env.example"
    fi
    ./scripts/generate_env_keys.sh

# Build the Airflow image
build: setup
    {{COMPOSE}} build

# One-command quickstart: keys, build, start, wait, connections
up: build
    {{COMPOSE}} up -d
    ./scripts/wait_for_airflow.sh
    ./scripts/setup_connections.sh
    @echo "Airflow UI: http://localhost:8080 (SimpleAuthManager: all admins)"

# Full DAG suite once (hook + operator + file engines)
bench:
    ./scripts/run_bench.sh

# Transfer compare with warmup + repeats; writes median summary JSON
bench-transfer:
    python3 scripts/bench/run_repeated.py --warmup {{WARMUP}} --repeats {{REPEATS}}

# Regenerate README chart PNGs from the measured summary (host matplotlib)
charts:
    python3 scripts/bench/plot_results.py

# Stop containers (keeps volumes)
down:
    {{COMPOSE}} down

# Stop containers and delete volumes
clean:
    {{COMPOSE}} down -v

# Unit tests (no compose Postgres required for most; DuckDB in-memory for adapter)
test:
    PYTHONPATH=include pytest tests/ -q

# Follow scheduler logs
logs:
    {{COMPOSE}} logs -f --tail=100 airflow-scheduler

# Show container status
ps:
    {{COMPOSE}} ps
