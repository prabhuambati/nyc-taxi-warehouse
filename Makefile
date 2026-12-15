.PHONY: up run test

MONTH ?= 2026-01
PARQUET_PATH ?= data/yellow_tripdata_$(MONTH).parquet
BRONZE_PATH ?= data/bronze/yellow_tripdata

up:
	docker compose up -d

run:
	@if [ -z "$(MONTH)" ]; then echo "MONTH is required (e.g. make run MONTH=2026-01)"; exit 1; fi
	PYTHONPATH=src python3 -c "from lakehouse.bronze import write_bronze_delta; write_bronze_delta('$(PARQUET_PATH)', '$(MONTH)', '$(BRONZE_PATH)')"

test:
	@echo "Test placeholder - pytest coming in Phase 2"
