.PHONY: up run test
up:
	docker compose up -d
run: 
	@echo "Pipeline placeholder for MONTH=$(MONTH)"
test:
	@echo "Test placeholder -pytest coming in Phase 2"