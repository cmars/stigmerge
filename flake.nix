{
  description = "stigmerge";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";

    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    crane.url = "github:ipetkov/crane";
  };

  outputs = { self, nixpkgs, flake-utils, rust-overlay, crane }:
    (flake-utils.lib.eachDefaultSystem (system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
        };
        rustToolchain = pkgs.rust-bin.stable."1.95.0".default;
        # Without this, crane builds with nixpkgs' rustc, not the pinned one.
        craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchain;
        arch = flake-utils.lib.system.system;

      in {

        devShells.default = pkgs.mkShell {
          buildInputs = (with pkgs; [
            cargo-watch
            (rustToolchain.override { extensions = [ "rust-src" ]; })
            rust-analyzer
            clang
            llvmPackages.llvm
            llvmPackages.libclang
            gnumake
            cmake
            capnproto
            protobuf
            pkg-config
            openssl
            flyctl
          ]);

          LIBCLANG_PATH="${pkgs.llvmPackages.libclang.lib}/lib";
        };

        packages.default = craneLib.buildPackage {
          pname = "stigmerge";
          src = ./.;

          buildInputs = with pkgs; [
            capnproto
            protobuf
            pkg-config
            openssl
          ];
        };
      }
    ));
}
