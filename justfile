# Resilient Relay - Development Tasks
# Run `just --list` to see all available commands

set dotenv-load

# Default recipe - show available commands
default:
    @just --list

# === Build Commands ===

# Build the project in debug mode
build:
    cargo build

# Build the project in release mode
build-release:
    cargo build --release

# Build with all features
build-all:
    cargo build --all-features

# === Test Commands ===

# Run all tests
test:
    cargo test

# Run tests with output
test-verbose:
    cargo test -- --nocapture

# Run only unit tests (no integration/simulation)
test-unit:
    cargo test --lib

# Run simulation tests
test-sim:
    cargo test -p simulation

# Run a specific test
test-one TEST:
    cargo test {{TEST}} -- --nocapture

# === Quality Commands ===

# Run clippy lints
clippy:
    cargo clippy --all-targets -- -D warnings

# Format code
fmt:
    cargo fmt

# Check formatting
fmt-check:
    cargo fmt -- --check

# Run all checks (fmt, clippy, test)
check: fmt-check clippy test

# Audit dependencies for security issues
audit:
    cargo audit

# === Docker Commands ===

# Build Docker image using Dockerfile
docker-build:
    docker build -t resilient-relay:latest \
        --build-arg GIT_COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo "unknown") \
        --build-arg GIT_TAG=$(git describe --tags --exact-match 2>/dev/null || echo "none") \
        .

# Build Docker image using Nix (if available)
docker-build-nix:
    nix build .#docker
    docker load < result

# Run Docker Compose stack (builds if needed)
docker-up: docker-build
    cd deploy/docker && docker compose up -d

# Run Docker Compose stack without rebuilding
docker-up-quick:
    cd deploy/docker && docker compose up -d

# Stop Docker Compose stack
docker-down:
    cd deploy/docker && docker compose down

# Stop and remove volumes
docker-clean:
    cd deploy/docker && docker compose down -v

# View Docker Compose logs
docker-logs:
    cd deploy/docker && docker compose logs -f

# View just relay logs
docker-logs-relay:
    cd deploy/docker && docker compose logs -f resilient-relay

# Restart relay container
docker-restart:
    cd deploy/docker && docker compose restart resilient-relay

# Shell into the relay container
docker-shell:
    docker exec -it resilient-relay /bin/bash

# Check relay health
docker-health:
    curl -s http://localhost:8081/healthz && echo " - healthy" || echo " - unhealthy"

# Check relay status
docker-status:
    curl -s http://localhost:8081/status | jq .

# View metrics
docker-metrics:
    curl -s http://localhost:9090/metrics | head -100

# === Kubernetes Commands ===

# Deploy to Kubernetes
k8s-deploy:
    kubectl apply -f deploy/k8s/namespace.yaml
    kubectl apply -f deploy/k8s/

# Delete Kubernetes deployment
k8s-delete:
    kubectl delete -f deploy/k8s/ --ignore-not-found

# Get Kubernetes status
k8s-status:
    kubectl -n resilient-relay get pods,svc,pvc

# View Kubernetes logs
k8s-logs POD="resilient-relay-0":
    kubectl -n resilient-relay logs -f {{POD}}

# Port-forward metrics
k8s-metrics:
    kubectl -n resilient-relay port-forward svc/resilient-relay-metrics 9090:9090

# Port-forward Grafana
k8s-grafana:
    kubectl -n resilient-relay port-forward svc/grafana 3000:3000

# === Development Commands ===

# Enter Nix development shell
dev:
    nix develop

# Watch and rebuild on changes
watch:
    cargo watch -x build

# Watch and run tests on changes
watch-test:
    cargo watch -x test

# Run the relay locally
run:
    cargo run -p resilient-relay -- --config deploy/docker/config.yaml

# Run with debug logging
run-debug:
    RUST_LOG=debug cargo run -p resilient-relay -- --config deploy/docker/config.yaml

# === Documentation Commands ===

# Generate documentation
doc:
    cargo doc --no-deps --open

# === Release Commands ===

# Create a release build and show binary info
release:
    cargo build --release
    @echo "Binary size:"
    @ls -lh target/release/resilient-relay
    @echo ""
    @echo "Dependencies:"
    @ldd target/release/resilient-relay 2>/dev/null || otool -L target/release/resilient-relay

# === Nix Commands ===

# Build with Nix
nix-build:
    nix build

# Run Nix checks
nix-check:
    nix flake check

# Update Nix flake inputs
nix-update:
    nix flake update

# Show Nix flake info
nix-info:
    nix flake show

# === Cleanup Commands ===

# Clean build artifacts
clean:
    cargo clean

# Clean everything including Nix results
clean-all: clean
    rm -f result result-*
