#!/usr/bin/env bash
# Build Docker images using Nix inside a Docker container
# This allows building Linux Docker images from macOS
#
# Usage:
#   ./build-docker.sh                # Build resilient-relay image
#   ./build-docker.sh test-sink      # Build test-sink image
#   ./build-docker.sh all            # Build both images

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Which image to build: resilient-relay, test-sink, or all
TARGET="${1:-resilient-relay}"

# Create output directory
mkdir -p "$PROJECT_DIR/result"

# Run nix build inside a Docker container with Nix installed
PLATFORM="${PLATFORM:-linux/arm64}"

build_image() {
    local name="$1"
    local nix_target="$2"
    local output_name="$3"

    echo "Building $name Docker image using Nix..."
    echo ""

    docker run --rm \
        --platform "$PLATFORM" \
        -v "$PROJECT_DIR:/workspace:delegated" \
        -v nix-store-cache:/nix \
        -v "$PROJECT_DIR/result:/output" \
        -w /workspace \
        nixos/nix:latest \
        sh -c "
            set -e

            # Configure nix
            mkdir -p ~/.config/nix
            cat > ~/.config/nix/nix.conf << EOF
experimental-features = nix-command flakes
filter-syscalls = false
sandbox = false
EOF

            echo 'Building $name Docker image...'

            # Build the Docker image and get the output path
            RESULT=\$(nix build .#$nix_target --no-link --print-out-paths -L 2>&1 | tee /dev/stderr | tail -1)

            echo ''
            echo 'Build complete!'
            echo \"Result path: \$RESULT\"

            # Copy the result to the output volume
            if [ -f \"\$RESULT\" ]; then
                cp \"\$RESULT\" /output/$output_name.tar.gz
                echo 'Image copied to /output/$output_name.tar.gz'
            else
                echo 'ERROR: Result file not found at' \"\$RESULT\"
                exit 1
            fi
        "

    echo ""
    echo "Build complete!"
    echo ""

    if [ -f "$PROJECT_DIR/result/$output_name.tar.gz" ]; then
        echo "Docker image saved to: $PROJECT_DIR/result/$output_name.tar.gz"
        echo ""
        echo "Loading image now..."
        docker load < "$PROJECT_DIR/result/$output_name.tar.gz"
    else
        echo "ERROR: Docker image not found"
        exit 1
    fi
}

case "$TARGET" in
    resilient-relay)
        build_image "resilient-relay" "docker" "resilient-relay"
        ;;
    test-sink)
        build_image "test-sink" "docker-test-sink" "test-sink"
        ;;
    all)
        build_image "resilient-relay" "docker" "resilient-relay"
        echo ""
        echo "=========================================="
        echo ""
        build_image "test-sink" "docker-test-sink" "test-sink"
        ;;
    *)
        echo "Unknown target: $TARGET"
        echo "Usage: $0 [resilient-relay|test-sink|all]"
        exit 1
        ;;
esac

echo ""
echo "Done!"
