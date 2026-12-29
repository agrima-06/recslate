.PHONY: up down test sim loadtest chaos eval demo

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

eval:
	python3 services/eval/evaluate_recommendations.py --num-titles 300 --num-profiles 60 --k 10

loadtest:
	python3 scripts/load_test.py --scenario all --requests-per-scenario 200

chaos:
	python3 scripts/chaos_drill.py

demo:
	@echo "Starting recslate web demo + serving API on http://127.0.0.1:8000 ..."
	python3 -m services.serving.api --host 127.0.0.1 --port 8000
