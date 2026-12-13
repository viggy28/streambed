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
        streambed = final.callPackage ./nix/package.nix { inherit buildInfo; };
      };

      packages = forAllSystems (pkgs: rec {
        streambed = pkgs.callPackage ./nix/package.nix { inherit buildInfo; };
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
