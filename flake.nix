{
  description = "Streambed: Postgres-to-Iceberg CDC engine";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs =
    { self, nixpkgs }:
    let
      inherit (nixpkgs) lib;

      # Streambed itself can build for x86_64-darwin (Intel macOS), but
      # nixpkgs removed that platform in release 26.11, so it is not here.
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      forAllSystems = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      # Take the Go release from the `go` line of go.mod, so go.mod is the one
      # source of the Go version. Only the major and minor numbers apply:
      # nixpkgs has one package for each minor release (for example go_1_26),
      # always at its latest patch release.
      goVersion =
        let
          found = builtins.match ".*\ngo ([0-9]+)\\.([0-9]+)[^\n]*\n.*" (builtins.readFile ./go.mod);
        in
        if found == null then throw "streambed flake: no `go` line found in go.mod" else found;
      goAttr = "go_${builtins.elemAt goVersion 0}_${builtins.elemAt goVersion 1}";

      streambedFor =
        pkgs:
        let
          go =
            pkgs.${goAttr} or (throw ''
              streambed flake: go.mod requires Go ${lib.concatStringsSep "." goVersion}, but the pinned nixpkgs has no `${goAttr}` package.
              Run `nix flake update` to get a nixpkgs revision that has this Go release.
            '');
        in
        pkgs.callPackage ./nix/package.nix {
          inherit buildInfo;
          buildGoModule = pkgs.buildGoModule.override { inherit go; };
        };

      # Build metadata for `streambed --version`.
      date = self.lastModifiedDate or "19700101000000";
      buildInfo = {
        version = "0-unstable-${builtins.substring 0 4 date}-${builtins.substring 4 2 date}-${builtins.substring 6 2 date}";
        commit = self.rev or self.dirtyRev or "unknown";
        inherit date;
      };
    in
    {
      overlays.default = final: _prev: {
        streambed = streambedFor final;
      };

      packages = forAllSystems (pkgs: rec {
        streambed = streambedFor pkgs;
        default = streambed;
      });

      devShells = forAllSystems (pkgs: {
        default = pkgs.callPackage ./nix/shell.nix {
          inherit (self.packages.${pkgs.stdenv.hostPlatform.system}) streambed;
        };
      });

      nixosModules = rec {
        streambed = import ./nix/module.nix self;
        default = streambed;
      };

      checks = forAllSystems (
        pkgs:
        {
          inherit (self.packages.${pkgs.stdenv.hostPlatform.system}) streambed;
        }
        // lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          nixos-module = pkgs.callPackage ./nix/test.nix { inherit self; };
        }
      );

      formatter = forAllSystems (pkgs: pkgs.nixfmt-rfc-style);
    };
}
