# The orders of every day. A new group of them is a file in infra/make, and nobody has to touch this one.
.DEFAULT_GOAL := help
.PHONY: help setup demo format check image stack

help: ## Show this list
	@grep --no-filename --extended-regexp '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

setup: ## Install the exact versions of uv.lock
	uv sync --frozen

demo: ## Run the whole platform on a simulated company, without services
	uv run --frozen atlas demo

format: ## Give the code its format
	uv run --frozen ruff check --fix .
	uv run --frozen ruff format .

check: ## What CI asks of the code: format, mistakes, types and tests
	uv run --frozen ruff format --check .
	uv run --frozen ruff check .
	uv run --frozen pyright
	uv run --frozen pytest --numprocesses auto --dist loadgroup

image: ## Build the image of Atlas
	docker build --target runtime --build-arg COMMIT=$$(git rev-parse HEAD) --tag atlas .

stack: ## Run one suite with containers: make stack SUITE=image
	python3 tools/ci/stack.py run tests/stack/$(SUITE)

-include infra/make/*.mk
