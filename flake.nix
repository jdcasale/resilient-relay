{
  description = "Resilient Relay - RAFT-replicated message relay service";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane.url = "github:ipetkov/crane";
    flake-utils.url = "github:numtide/flake-utils";
    nix2container = {
      url = "github:nlewo/nix2container";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, rust-overlay, crane, flake-utils, nix2container, ... }:
    let
      # Systems we support for development
      supportedSystems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin" ];

      # Helper to generate outputs for each system
      forAllSystems = nixpkgs.lib.genAttrs supportedSystems;

      # Linux system for Docker builds - x86_64-linux for AWS EC2 instances
      linuxSystem = "x86_64-linux";

      # Get nixpkgs for a specific system
      nixpkgsFor = system: import nixpkgs {
        inherit system;
        overlays = [ (import rust-overlay) ];
      };

      # Linux pkgs for Docker image
      linuxPkgs = nixpkgsFor linuxSystem;

      # nix2container for fast image builds
      n2c = nix2container.packages.${linuxSystem}.nix2container;

      # Rust toolchain for Linux builds - use 1.89
      linuxRustToolchain = linuxPkgs.rust-bin.stable."1.89.0".default;

      # Crane lib for Linux
      linuxCraneLib = (crane.mkLib linuxPkgs).overrideToolchain linuxRustToolchain;

      # Common arguments for crane builds (Linux)
      linuxBuildInputs = with linuxPkgs; [
        openssl
        rocksdb
        zstd
        snappy
        lz4
        bzip2
      ];

      linuxNativeBuildInputs = with linuxPkgs; [
        pkg-config
        protobuf
        cmake
        clang
        llvmPackages.libclang
        gcc
        gnumake
      ];

      # Filter source
      src = linuxPkgs.lib.cleanSourceWith {
        src = linuxCraneLib.path ./.;
        filter = path: type:
          (linuxCraneLib.filterCargoSources path type)
          || (builtins.match ".*\\.proto$" path != null)
          || (builtins.match ".*/proto/.*" path != null);
      };

      commonArgs = {
        inherit src;
        pname = "resilient-relay";
        version = "0.1.0";

        buildInputs = linuxBuildInputs;
        nativeBuildInputs = linuxNativeBuildInputs;

        LIBCLANG_PATH = "${linuxPkgs.llvmPackages.libclang.lib}/lib";
        # Use system rocksdb - pin to version in nixpkgs
        ROCKSDB_LIB_DIR = "${linuxPkgs.rocksdb}/lib";
        ROCKSDB_INCLUDE_DIR = "${linuxPkgs.rocksdb}/include";
        SNAPPY_LIB_DIR = "${linuxPkgs.snappy}/lib";

        GIT_COMMIT = if (self ? rev) then builtins.substring 0 7 self.rev else "unknown";
        GIT_TAG = if (self ? rev) then "nix-${builtins.substring 0 7 self.rev}" else "dev";
      };

      # Build dependencies
      cargoArtifacts = linuxCraneLib.buildDepsOnly commonArgs;

      # Build the resilient-relay binary
      resilient-relay-linux = linuxCraneLib.buildPackage (commonArgs // {
        inherit cargoArtifacts;
        cargoExtraArgs = "-p resilient-relay";
      });

      # Build the test-sink binary
      test-sink-linux = linuxCraneLib.buildPackage (commonArgs // {
        inherit cargoArtifacts;
        pname = "test-sink";
        cargoExtraArgs = "-p test-sink";
      });

      # Build the verification-sink binary
      verification-sink-linux = linuxCraneLib.buildPackage (commonArgs // {
        inherit cargoArtifacts;
        pname = "verification-sink";
        cargoExtraArgs = "-p verification-sink";
      });

      # Docker image for resilient-relay using nix2container
      dockerImage = n2c.buildImage {
        name = "resilient-relay";
        tag = if (self ? rev) then builtins.substring 0 7 self.rev else "latest";

        copyToRoot = linuxPkgs.buildEnv {
          name = "resilient-relay-root";
          paths = [
            resilient-relay-linux
            linuxPkgs.cacert
            linuxPkgs.tzdata
            linuxPkgs.bashInteractive
            linuxPkgs.coreutils
            linuxPkgs.linuxPackages.perf
            linuxPkgs.inferno
          ];
          pathsToLink = [ "/bin" "/etc" "/share" ];
        };

        config = {
          entrypoint = [ "${resilient-relay-linux}/bin/resilient-relay" ];
          cmd = [ "--config" "/etc/relay/config.yaml" ];

          exposedPorts = {
            "8081/tcp" = {};
            "9000/tcp" = {};
            "9090/tcp" = {};
          };

          env = [
            "SSL_CERT_FILE=${linuxPkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
            "TZDIR=${linuxPkgs.tzdata}/share/zoneinfo"
            "CONFIG_FILE=/etc/relay/config.yaml"
          ];

          labels = {
            "org.opencontainers.image.title" = "Resilient Relay";
            "org.opencontainers.image.description" = "RAFT-replicated message relay service";
            "org.opencontainers.image.version" = if (self ? rev) then builtins.substring 0 7 self.rev else "dev";
          };

          volumes = {
            "/var/lib/relay" = {};
            "/etc/relay" = {};
          };

          workingDir = "/var/lib/relay";
        };

        maxLayers = 125;
      };

      # Docker image for test-sink using nix2container
      testSinkDockerImage = n2c.buildImage {
        name = "test-sink";
        tag = if (self ? rev) then builtins.substring 0 7 self.rev else "latest";

        copyToRoot = linuxPkgs.buildEnv {
          name = "test-sink-root";
          paths = [
            test-sink-linux
            linuxPkgs.cacert
            linuxPkgs.tzdata
            linuxPkgs.bashInteractive
            linuxPkgs.coreutils
          ];
          pathsToLink = [ "/bin" "/etc" "/share" ];
        };

        config = {
          entrypoint = [ "${test-sink-linux}/bin/test-sink" ];
          cmd = [ "--addr" "0.0.0.0:8080" "--metrics-addr" "0.0.0.0:9090" ];

          exposedPorts = {
            "8080/tcp" = {};
            "9090/tcp" = {};
          };

          env = [
            "SSL_CERT_FILE=${linuxPkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
            "TZDIR=${linuxPkgs.tzdata}/share/zoneinfo"
            "RUST_LOG=info"
          ];

          labels = {
            "org.opencontainers.image.title" = "Test Sink";
            "org.opencontainers.image.description" = "Test sink service for resilient-relay";
            "org.opencontainers.image.version" = if (self ? rev) then builtins.substring 0 7 self.rev else "dev";
          };
        };

        maxLayers = 50;
      };

      # Docker image for verification-sink using nix2container
      verificationSinkDockerImage = n2c.buildImage {
        name = "verification-sink";
        tag = if (self ? rev) then builtins.substring 0 7 self.rev else "latest";

        copyToRoot = linuxPkgs.buildEnv {
          name = "verification-sink-root";
          paths = [
            verification-sink-linux
            linuxPkgs.cacert
            linuxPkgs.tzdata
            linuxPkgs.bashInteractive
            linuxPkgs.coreutils
          ];
          pathsToLink = [ "/bin" "/etc" "/share" ];
        };

        config = {
          entrypoint = [ "${verification-sink-linux}/bin/verification-sink" ];
          cmd = [
            "--data-dir" "/var/lib/verification"
            "--grpc-addr" "0.0.0.0:8080"
            "--http-addr" "0.0.0.0:8081"
            "--metrics-addr" "0.0.0.0:9090"
          ];

          exposedPorts = {
            "8080/tcp" = {};
            "8081/tcp" = {};
            "9090/tcp" = {};
          };

          env = [
            "SSL_CERT_FILE=${linuxPkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
            "TZDIR=${linuxPkgs.tzdata}/share/zoneinfo"
            "RUST_LOG=info"
          ];

          labels = {
            "org.opencontainers.image.title" = "Verification Sink";
            "org.opencontainers.image.description" = "Verification sink for exactly-once delivery validation";
            "org.opencontainers.image.version" = if (self ? rev) then builtins.substring 0 7 self.rev else "dev";
          };

          volumes = {
            "/var/lib/verification" = {};
          };

          workingDir = "/var/lib/verification";
        };

        maxLayers = 50;
      };

    in
    {
      # Docker images are only available on Linux (but can be built from macOS with --system)
      packages.x86_64-linux = {
        default = resilient-relay-linux;
        resilient-relay = resilient-relay-linux;
        test-sink = test-sink-linux;
        verification-sink = verification-sink-linux;
        # nix2container outputs - use .copyToDockerDaemon to load into Docker
        docker = dockerImage.copyToDockerDaemon;
        docker-image = dockerImage;
        docker-test-sink = testSinkDockerImage.copyToDockerDaemon;
        docker-test-sink-image = testSinkDockerImage;
        docker-verification-sink = verificationSinkDockerImage.copyToDockerDaemon;
        docker-verification-sink-image = verificationSinkDockerImage;
      };

      packages.aarch64-linux = {
        default = resilient-relay-linux;
        resilient-relay = resilient-relay-linux;
        test-sink = test-sink-linux;
        verification-sink = verification-sink-linux;
        # nix2container outputs - use .copyToDockerDaemon to load into Docker
        docker = dockerImage.copyToDockerDaemon;
        docker-image = dockerImage;
        docker-test-sink = testSinkDockerImage.copyToDockerDaemon;
        docker-test-sink-image = testSinkDockerImage;
        docker-verification-sink = verificationSinkDockerImage.copyToDockerDaemon;
        docker-verification-sink-image = verificationSinkDockerImage;
      };

      # Development shells for all systems
      devShells = forAllSystems (system:
        let
          pkgs = nixpkgsFor system;
          rustToolchain = pkgs.rust-bin.stable.latest.default.override {
            extensions = [ "rust-src" "rust-analyzer" ];
          };

          buildInputs = with pkgs; [
            openssl
            rocksdb
            zstd
            snappy
            lz4
            bzip2
          ] ++ pkgs.lib.optionals pkgs.stdenv.isDarwin (with pkgs.darwin.apple_sdk.frameworks; [
            Security
            SystemConfiguration
            CoreFoundation
          ] ++ [ pkgs.libiconv ]);

          nativeBuildInputs = with pkgs; [
            pkg-config
            protobuf
            cmake
            clang
            llvmPackages.libclang
          ];
        in
        {
          default = pkgs.mkShell {
            inherit buildInputs nativeBuildInputs;

            packages = with pkgs; [
              rustToolchain
              cargo-watch
              cargo-edit
              just
              jq
            ];

            LIBCLANG_PATH = "${pkgs.llvmPackages.libclang.lib}/lib";
            ROCKSDB_LIB_DIR = "${pkgs.rocksdb}/lib";
            ROCKSDB_INCLUDE_DIR = "${pkgs.rocksdb}/include";
            SNAPPY_LIB_DIR = "${pkgs.snappy}/lib";
            RUST_BACKTRACE = "1";

            shellHook = ''
              echo "Resilient Relay Development Shell"
              echo ""
              echo "Build Docker image:"
              echo "  nix build .#docker --system x86_64-linux"
              echo "  docker load < result"
              echo ""
            '';
          };
        }
      );
    };
}
