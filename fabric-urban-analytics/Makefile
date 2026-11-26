PY ?= python

.PHONY: install fixtures validate run dq test test-unit test-spark lint docs warehouse-sql dashboard check-items wheel integrations-up

install:            ## dev install
	$(PY) -m pip install -e ".[dev]"

fixtures:           ## synthetic API responses for local runs
	$(PY) scripts/generate_fixtures.py

validate:
	ua validate && ua --env dev validate && ua --env prod validate && $(PY) scripts/check_fabric_items.py

run: fixtures       ## full local pipeline into ./.lake
	ua run --env local --layers bronze,silver,quality,gold,quality_gold

dq:
	ua dq --tables all --html reports/dq.html

test-unit:
	pytest tests/unit -q

test-spark:
	pytest tests/spark -q

test: lint validate test-unit test-spark

lint:
	ruff check .

docs:               ## regenerate data dictionary + lineage from metadata
	ua docs

warehouse-sql:      ## regenerate Warehouse DDL/load proc from the local gold layer
	$(PY) scripts/generate_warehouse_sql.py

dashboard:          ## rebuild the Grafana dashboard JSON
	$(PY) integrations/weather_tsdb/grafana/build_dashboard.py

check-items:
	$(PY) scripts/check_fabric_items.py

wheel:
	$(PY) -m pip install build && $(PY) -m build --wheel

integrations-up:
	cd integrations && docker compose up -d --build
