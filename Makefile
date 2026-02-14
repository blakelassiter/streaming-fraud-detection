.PHONY: up down restart status logs clean \
        setup setup-topics setup-schemas \
        build build-flink \
        check-health wait-healthy

# Use the minimal compose for now (Phase 1)
COMPOSE_FILE := docker-compose.minimal.yml
COMPOSE := docker compose -f $(COMPOSE_FILE)

# ============================================================
# Core Lifecycle
# ============================================================

up: ## Start all services
	$(COMPOSE) up -d
	@echo ""
	@echo "Services starting. Run 'make wait-healthy' to wait for readiness."

down: ## Stop all services
	$(COMPOSE) down

restart: down up ## Restart all services

status: ## Show service status
	$(COMPOSE) ps

logs: ## Tail all service logs
	$(COMPOSE) logs -f

clean: ## Stop services, remove volumes, clean build artifacts
	$(COMPOSE) down -v --remove-orphans
	cd flink-jobs && mvn clean -q

# ============================================================
# Setup
# ============================================================

setup: setup-topics setup-schemas ## Full setup: topics + schemas

setup-topics: ## Create Kafka topics
	@bash scripts/setup-topics.sh

setup-schemas: ## Register Avro schemas in Schema Registry
	@bash scripts/register-schemas.sh

# ============================================================
# Build
# ============================================================

build: build-flink ## Build all components

build-flink: ## Build Flink jobs (mvn package)
	cd flink-jobs && mvn clean package -DskipTests -q
	@echo "Flink jobs built successfully."

# ============================================================
# Health Checks
# ============================================================

check-health: ## Check service health
	@bash scripts/check-health.sh

wait-healthy: ## Wait until all services are healthy
	@echo "Waiting for services to be healthy..."
	@for i in $$(seq 1 60); do \
		if bash scripts/check-health.sh > /dev/null 2>&1; then \
			echo "All services healthy."; \
			exit 0; \
		fi; \
		echo "  Attempt $$i/60 - waiting 5s..."; \
		sleep 5; \
	done; \
	echo "Timed out waiting for services."; \
	exit 1

# ============================================================
# Monitoring (shortcuts)
# ============================================================

open-flink: ## Open Flink Web UI
	@echo "Opening http://localhost:8082"
	@which xdg-open > /dev/null 2>&1 && xdg-open http://localhost:8082 || echo "Open http://localhost:8082 in your browser"

# ============================================================
# Utilities
# ============================================================

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
