.PHONY: up down test sim loadtest chaos

up:
	docker compose up -d

down:
	docker compose down

test:
	@if python3 -c "import pytest" >/dev/null 2>&1; then \
		python3 -m pytest -q; \
	else \
		python3 -m unittest discover -s tests -v; \
	fi

sim:
	python3 scripts/seed_catalog.py --num-titles 1000 --num-profiles 20000 --output-dir data/seed
	python3 scripts/simulate_events.py --num-titles 1000 --num-profiles 20000 --num-events 500

loadtest:
	@echo "[placeholder] Phase 3+: run homepage p95 latency and throughput load tests."

chaos:
	@echo "[placeholder] Phase 3+: run fault-injection drills (Redis outage, ranker timeout, late events)."
