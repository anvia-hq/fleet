{
  description = "fleet — fast hardware-isolated microVM sandbox runtime";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "aarch64-darwin"
        "aarch64-linux"
        "x86_64-linux"
      ];
      # Single source of truth: the workspace version in Cargo.toml.
      workspaceVersion = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;
      eachSystem = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = eachSystem (
        pkgs:
        {
          default = pkgs.rustPlatform.buildRustPackage {
            pname = "fleet";
            version = workspaceVersion;
            src = pkgs.lib.cleanSource ./.;
            cargoLock.lockFile = ./Cargo.lock;
            # Build all workspace binaries: fleet, fleet-shim, fleet-server, fleet-mcp, fleet-agent.
            cargoBuildFlags = [ "--workspace" ];
            # Run pure deterministic unit tests inside the Nix sandbox; socket/network tests run via `cargo test --workspace`.
            cargoTestFlags = [
              "-p"
              "fleet-core"
              "-p"
              "fleet-proto"
            ];
          };
        }
        // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          fleet-agent-musl = pkgs.pkgsStatic.rustPlatform.buildRustPackage {
            pname = "fleet-agent";
            version = workspaceVersion;
            src = pkgs.lib.cleanSource ./.;
            cargoLock.lockFile = ./Cargo.lock;
            cargoBuildFlags = [
              "-p"
              "fleet-agent"
              "--bin"
              "fleet-agent"
            ];
            doCheck = false;
          };
        }
      );

      devShells = eachSystem (pkgs: {
        default = pkgs.mkShell {
          packages =
            with pkgs;
            [
              cargo
              rustc
              rustfmt
              clippy
              rust-analyzer
              pkg-config
              shellcheck
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
              e2fsprogs
            ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          shellHook = ''
            echo "fleet dev shell — $(cargo --version)"
            echo "check:   cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace"
            echo "macOS:   ./scripts/build-guest-agent.sh && ./scripts/build-libkrun-macos.sh debug"
            echo "Linux:   ./scripts/build-libkrun-linux.sh debug  (or --driver firecracker with KVM)"
            echo "package: ./scripts/package-release.sh release"
          '';
        };
      });

      formatter = eachSystem (pkgs: pkgs.nixfmt);
    };
}
