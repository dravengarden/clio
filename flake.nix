{
  description = "Clio — low-cost, multi-language observability core, high-speed segmented log store & CLI";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
  inputs.rust-overlay = {
    url = "github:oxalica/rust-overlay";
    inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
    }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
      };
      rustToolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
      clioFor =
        platformPkgs: extra:
        (platformPkgs.makeRustPlatform {
          cargo = rustToolchain;
          rustc = rustToolchain;
        }).buildRustPackage
          (
            extra
            // {
              pname = "clio";
              version = "0.1.0";
              src = ./.;
              cargoRoot = "rust";
              buildAndTestSubdir = "rust";
              cargoLock.lockFile = ./rust/Cargo.lock;
              cargoBuildFlags = [
                "-p"
                "clio-cli"
              ];
              nativeBuildInputs = [ pkgs.pkg-config ];
              meta = {
                description = "Clio — low-cost observability query and log store CLI";
                mainProgram = "clio";
                platforms = pkgs.lib.platforms.linux;
              };
            }
          );
      clio = clioFor pkgs {
        cargoTestFlags = [ "--workspace" ];
      };
      clio-static = clioFor pkgs.pkgsCross.musl64 {
        doCheck = false;
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS = "-C target-feature=+crt-static";
      };
    in
    {
      packages.${system} = {
        default = clio;
        inherit clio clio-static;
      };
      apps.${system}.default = {
        type = "app";
        program = "${clio}/bin/clio";
        meta.mainProgram = "clio";
      };
      devShells.${system}.default = pkgs.mkShell {
        packages = [
          rustToolchain
          pkgs.go
          pkgs.nodejs_22
          pkgs.typescript
          pkgs.python3
          pkgs.just
          pkgs.jq
          pkgs.nixfmt
          pkgs.pkg-config
        ];
      };
      formatter.${system} = pkgs.nixfmt;
    };
}
