.PHONY: app api ui stop clean test bench lint fmt typecheck ui-build ci help

# --- Run everything ---

app: ui/node_modules ## Start backend (port 8000) + frontend (port 3000)
	@echo "Starting Headwater..."
	@echo "  Backend:  http://localhost:8000"
	@echo "  Frontend: http://localhost:3000"
	@echo "  API docs: http://localhost:8000/docs"
	@echo ""
	@trap 'kill 0' INT TERM; \
	uv run uvicorn headwater.api.app:app --host 0.0.0.0 --port 8000 --reload --log-level info 2>&1 | sed 's/^/[api] /' & \
	(cd ui && npm run dev) 2>&1 | sed 's/^/[ui]  /' & \
	wait

# --- Individual services ---

api: ## Start backend only (port 8000)
	uv run uvicorn headwater.api.app:app --host 0.0.0.0 --port 8000 --reload --log-level info

ui: ui/node_modules ## Start frontend only (port 3000)
	cd ui && npm run dev

# --- Quality ---

test: ## Run all Python tests
	uv run pytest -v

bench: ## Run the trust benchmark; fails if a target is missed
	uv run python -m bench.run

lint: ## Run ruff lint check
	uv run ruff check .

fmt: ## Auto-format with ruff
	uv run ruff format .

typecheck: ## Run pyright on the headwater package and the benchmark
	uv run pyright headwater bench

# Reinstall UI packages only when the lock file changes.
ui/node_modules: ui/package-lock.json
	cd ui && npm ci
	@touch ui/node_modules

ui-build: ui/node_modules ## Build the frontend
	cd ui && npm run build

ci: lint test bench ui-build ## Run backend and frontend checks

# --- Cleanup ---

stop: ## Kill any running headwater processes
	@-pkill -f "uvicorn headwater" 2>/dev/null || true
	@-pkill -f "next dev" 2>/dev/null || true
	@echo "Stopped."

clean: stop ## Stop + remove caches
	@rm -rf .pytest_cache __pycache__ headwater/__pycache__
	@rm -rf ui/.next
	@echo "Cleaned."

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  make %-10s %s\n", $$1, $$2}'
