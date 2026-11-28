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
    in
    {
      devShells.${system}.default = pkgs.mkShell {
        packages = [
          rustToolchain
          pkgs.go
          pkgs.nodejs_22
          pkgs.just
          pkgs.jq
          pkgs.nixfmt
          pkgs.pkg-config
        ];
      };
      formatter.${system} = pkgs.nixfmt;
    };
}
