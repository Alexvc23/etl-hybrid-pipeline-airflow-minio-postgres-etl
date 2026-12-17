COMPOSE     := docker compose
PYTHON      ?= python3
VENV_DIR    := .venv
VENV_PIP    := $(VENV_DIR)/bin/pip
SERVICE     ?=

.DEFAULT_GOAL := help

.PHONY: help env venv up build restart rebuild ps logs shell \
        down clean-volumes clean-images-local clean-images-all \
        clean-docker clean-pycache clean-venv clean-env clean-all nuke

##@ Help

help: ## Show available commands
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Local Environment Setup

env: ## Create .env from .env.example with fresh secrets (skips if .env exists)
	@if [ -f .env ]; then \
		echo ".env already exists — skipping."; \
	else \
		cp .env.example .env && \
		python3 -c 'import base64, os, pathlib, secrets; p = pathlib.Path(".env"); t = p.read_text(); t = t.replace("replace-with-32-byte-base64-fernet-key", base64.urlsafe_b64encode(os.urandom(32)).decode()).replace("replace-with-random-secret-string", secrets.token_urlsafe(32)); p.write_text(t)' && \
		echo "Created .env with generated Fernet key and JWT secret."; \
	fi

venv: ## Create local .venv and install pandas, pyarrow, requests, ipykernel
	@if [ ! -d "$(VENV_DIR)" ]; then \
		echo "Creating virtual environment in $(VENV_DIR) using $(PYTHON)..."; \
		$(PYTHON) -m venv $(VENV_DIR); \
	else \
		echo "$(VENV_DIR) already exists — updating packages."; \
	fi
	$(VENV_PIP) install --upgrade pip
	$(VENV_PIP) install pandas pyarrow requests ipykernel
	@echo "Done. Activate in your shell with: source $(VENV_DIR)/bin/activate"

##@ Infrastructure (Docker Compose)

up: env ## Start containers in detached mode (no image rebuild)
	$(COMPOSE) up -d

build: env ## Build the custom Airflow image and start the stack
	$(COMPOSE) up -d --build

restart: ## Restart running containers without recreating them
	$(COMPOSE) restart

rebuild: ## Wipe volumes, rebuild Airflow image, and start fresh
	$(MAKE) clean-volumes
	$(MAKE) build

ps: ## Show status of project containers
	$(COMPOSE) ps

logs: ## Tail logs for all services (or one: make logs SERVICE=airflow-scheduler)
	$(COMPOSE) logs -f $(SERVICE)

shell: ## Open an interactive Bash shell inside airflow-scheduler
	$(COMPOSE) exec airflow-scheduler bash

##@ Cleanup & Deletion (Least -> Most Destructive)

down: ## Stop and remove containers & network (keeps volumes and images)
	$(COMPOSE) down --remove-orphans

clean-volumes: ## Stop stack and delete named volumes (postgres-data, minio-data, airflow-logs)
	$(COMPOSE) down -v --remove-orphans

clean-images-local: ## Stop stack and remove only the locally built Airflow image
	$(COMPOSE) down --rmi local --remove-orphans

clean-images-all: ## Stop stack and remove ALL project images (built + pulled)
	$(COMPOSE) down --rmi all --remove-orphans

clean-docker: ## Full Docker wipe: containers, network, orphans, volumes, and all images
	$(COMPOSE) down -v --rmi all --remove-orphans

clean-pycache: ## Remove __pycache__, .pytest_cache, .ipynb_checkpoints, and *.py[cod] outside .venv
	find . -path "./$(VENV_DIR)" -prune -o -type d \( -name "__pycache__" -o -name ".pytest_cache" -o -name ".ipynb_checkpoints" \) -prune -exec rm -rf {} +
	find . -path "./$(VENV_DIR)" -prune -o -type f \( -name "*.pyc" -o -name "*.pyo" -o -name "*.pyd" \) -delete

clean-venv: ## Delete the local .venv directory
	rm -rf $(VENV_DIR)

clean-env: ## Delete .env (removes local secrets)
	rm -f .env

clean-all: clean-docker clean-venv clean-pycache ## Wipe Docker stack + .venv + Python caches (keeps .env)

nuke: clean-all clean-env ## Complete factory reset (also deletes .env)
