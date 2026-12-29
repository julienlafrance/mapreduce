.DEFAULT_GOAL := help
WORKERS ?= 4
CORES ?= 1
ARGS ?=
SIZE ?= 200

.PHONY: help install demo test lint rust bench bench-scaling bench-compression figures clean

help:    ## List the targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

# --inexact: keep the Rust module if it has already been built
install: ## Create the environment and install the project
	uv sync --locked --inexact

demo/corpus:
	uv run python demo/make_corpus.py demo/corpus

demo: demo/corpus ## Count a synthetic corpus and check the result (CORES=4, ARGS=--rust)
	uv run mapreduce $(WORKERS) --local --data-dir demo/corpus --cores-per-worker $(CORES) $(ARGS)
	uv run python demo/check_counts.py demo/corpus output/sorted

test:    ## Run the tests
	uv run pytest

lint:    ## Static checks
	uv run ruff check .
	uv run ruff format --check .

# The variable allows Python versions newer than those PyO3 0.23 knows (3.14 and later)
rust:    ## Build the optional Rust module (needs cargo)
	@command -v cargo >/dev/null || { echo "cargo not found: install Rust (https://rustup.rs)"; exit 1; }
	PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1 uv pip install --reinstall ./rust

bench:   ## Python against Rust, 3 trials per point, CSV in output/bench (SIZE in MiB; after make rust)
	uv run python benchmarks/bench.py engines --size $(SIZE)

bench-scaling: ## 1, 2, 4 and 8 workers on this machine, CSV in output/bench (SIZE in MiB)
	uv run python benchmarks/bench.py scaling --size $(SIZE)

bench-compression: demo/corpus ## Compression of the data exchanged between workers, CSV in output/bench
	uv sync --locked --inexact --group bench
	uv run --group bench python benchmarks/bench_compression.py demo/corpus

figures: ## Rebuild the tables and figures of results/ from the raw logs and CSV files
	uv sync --locked --inexact --group plots
	uv run python scripts/extract_runs.py
	uv run --group plots python scripts/summarise_runs.py
	uv run --group plots python scripts/plot_results.py

clean:   ## Remove the generated files
	rm -rf output demo/corpus rust/target
