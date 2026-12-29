.PHONY: up down test sim loadtest chaos

up:
	docker compose up -d

down:
	docker compose down

test:
	@echo "[placeholder] Phase 2+: run pytest unit and contract tests (sqlite:///:memory: + in-memory fake cache)."

sim:
	@echo "[placeholder] Phase 2+: run synthetic viewing & impression traffic simulator."

loadtest:
	@echo "[placeholder] Phase 2+: run homepage p95 latency and throughput load tests."

chaos:
	@echo "[placeholder] Phase 2+: run fault-injection drills (Redis outage, ranker timeout, late events)."
