# ──────────────────────────────────────────────────────────────────────────────
# Medallion Lakehouse — Makefile
# Common commands for setup, ingestion, quality, and transformation.
# Usage: make <target>
# ──────────────────────────────────────────────────────────────────────────────

PYTHON      = python
YEAR        = 2024
MONTHS      = 1
START_DATE  = 2024-01-01
END_DATE    = 2024-01-31
CHECK_DATE  = 2024-01-01

.PHONY: help install init-dirs init-catalog ingest-taxi ingest-weather \
        quality-check ingest quality transform test lint clean

# ── Help ───────────────────────────────────────────────────────────────────────
help:
	@echo ""
	@echo "Medallion Lakehouse — Available Commands"
	@echo "────────────────────────────────────────"
	@echo "  make install          Install Python dependencies"
	@echo "  make init             Full first-time setup (dirs + catalog)"
	@echo "  make ingest-taxi      Ingest NYC Taxi data (YEAR=2024 MONTHS='1 2 3')"
	@echo "  make ingest-weather   Ingest weather data (START_DATE / END_DATE)"
	@echo "  make quality-check    Run Great Expectations DQ checks (CHECK_DATE)"
	@echo "  make ingest           Ingest taxi + weather + run quality checks"
	@echo "  make transform        Run dbt Silver + Gold transformations"
	@echo "  make test             Run pytest unit tests"
	@echo "  make lint             Run flake8 + sqlfluff"
	@echo "  make clean            Remove downloaded raw files"
	@echo ""

# ── Setup ──────────────────────────────────────────────────────────────────────
install:
	pip install -r requirements.txt

init-dirs:
	mkdir -p data/raw/taxi data/raw/weather data/warehouse logs

init-catalog: init-dirs
	$(PYTHON) warehouse/create_tables.py

init: install init-catalog
	@echo ""
	@echo "✅ Setup complete. Run 'make ingest' to load your first month of data."
	@echo ""

# ── Ingestion ──────────────────────────────────────────────────────────────────
ingest-taxi:
	$(PYTHON) ingestion/ingest_taxi.py --year $(YEAR) --month $(MONTHS)

ingest-weather:
	$(PYTHON) ingestion/ingest_weather.py --start $(START_DATE) --end $(END_DATE)

quality-check:
	$(PYTHON) quality/run_quality_checks.py --date $(CHECK_DATE)

# Run full ingestion pipeline: taxi → weather → quality checks
ingest: ingest-taxi ingest-weather quality-check
	@echo "✅ Ingestion complete. Run 'make transform' for Silver + Gold."

# ── Transformation ─────────────────────────────────────────────────────────────
transform:
	cd transform && dbt run && dbt test

transform-silver:
	cd transform && dbt run --select silver

transform-gold:
	cd transform && dbt run --select gold

dbt-docs:
	cd transform && dbt docs generate && dbt docs serve

# ── Testing & Linting ──────────────────────────────────────────────────────────
test:
	pytest tests/ -v --tb=short

lint:
	flake8 ingestion/ warehouse/ quality/ --max-line-length=100
	cd transform && sqlfluff lint models/

# ── Utility ────────────────────────────────────────────────────────────────────
clean:
	rm -rf data/raw/
	@echo "Raw files removed. Iceberg warehouse data kept."

clean-all:
	rm -rf data/
	@echo "All data removed including warehouse."

# ── Example: ingest Jan–Mar 2024 ──────────────────────────────────────────────
demo:
	$(MAKE) ingest YEAR=2024 MONTHS="1 2 3" \
	        START_DATE=2024-01-01 END_DATE=2024-03-31 CHECK_DATE=2024-01-01
	$(MAKE) transform
