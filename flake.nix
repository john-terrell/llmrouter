{
  description = "Least-busy OpenAI-compatible router for a fleet of inference engines";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-25.05";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        router = pkgs.rustPlatform.buildRustPackage {
          pname = "llmrouter";
          version = "0.1.0";
          src = self;
          # No dependencies; recompute with `nix build` if Cargo.toml ever grows any.
          cargoHash = "sha256-sE394tFCHtjh7CDdRtLO9qTsp9UQn3LsOYsUI0SbEUc=";
          doCheck = false;
        };
      in
      {
        packages = {
          inherit router;
          default = router;
        };
        devShells.default = pkgs.mkShell {
          packages = [ pkgs.cargo pkgs.rustc pkgs.clippy ];
        };
        formatter = pkgs.nixfmt-rfc-style;
      });
}
