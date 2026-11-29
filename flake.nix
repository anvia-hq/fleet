{
  description = "fleet — fast hardware-isolated microVM sandbox runtime";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "aarch64-darwin"
        "x86_64-darwin"
        "aarch64-linux"
        "x86_64-linux"
      ];
      eachSystem = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = eachSystem (pkgs: {
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "fleet";
          version = "0.1.0";
          src = pkgs.lib.cleanSource ./.;
          cargoLock.lockFile = ./Cargo.lock;
          # Build all workspace binaries: fleet, fleet-shim, fleet-server, fleet-agent.
          cargoBuildFlags = [ "--workspace" ];
          # Run pure deterministic unit tests inside the Nix sandbox; socket/network tests run via `cargo test --workspace`.
          cargoTestFlags = [ "-p" "fleet-core" "-p" "fleet-proto" ];
        };
      });

      devShells = eachSystem (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            cargo
            rustc
            rustfmt
            clippy
            rust-analyzer
          ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          shellHook = ''
            echo "fleet dev shell — $(cargo --version)"
            echo "check: cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace"
            echo "libkrun: ./scripts/build-guest-agent.sh && ./scripts/build-libkrun-macos.sh debug"
          '';
        };
      });

      formatter = eachSystem (pkgs: pkgs.nixfmt);
    };
}
