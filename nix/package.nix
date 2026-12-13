{
  lib,
  buildGoModule,
  buildInfo ? {
    version = "dev";
    commit = "unknown";
    date = "unknown";
  },
}:

buildGoModule {
  pname = "streambed";
  inherit (buildInfo) version;

  # Only the files that the binary needs. A change to docs, the site or the
  # demo does not cause a rebuild.
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../go.mod
      ../go.sum
      ../cmd
      ../config
      ../internal
    ];
  };

  # Hash of the Go module dependencies. After a change to go.mod or go.sum,
  # set this to lib.fakeHash, build, and copy the hash that Nix prints.
  vendorHash = "sha256-U+gBnr2OkKnuRiQuY0Ttwe9FuRftwUUp3/CJOmfqs70=";

  # The DuckDB Go bindings keep prebuilt static libraries in module
  # directories that contain no Go package. `go mod vendor` drops such
  # directories, so use a module proxy directory as an alternative.
  proxyVendor = true;

  subPackages = [ "cmd/streambed" ];

  # go-duckdb and go-sqlite3 are cgo packages. buildGoModule supplies the C
  # and C++ toolchain from stdenv.
  env.CGO_ENABLED = 1;

  ldflags = [
    "-s"
    "-w"
    "-X main.version=${buildInfo.version}"
    "-X main.commit=${buildInfo.commit}"
    "-X main.date=${buildInfo.date}"
  ];

  # TestRunSnapshotsDuckLake downloads the DuckLake extension for DuckDB.
  # The Nix build sandbox has no network access, so skip that test.
  checkFlags = [ "-skip=^TestRunSnapshotsDuckLake$" ];

  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    $out/bin/streambed --version | grep -F "${buildInfo.version}"
    runHook postInstallCheck
  '';

  meta = {
    description = "Postgres-to-Iceberg CDC engine with a Postgres-compatible query server";
    homepage = "https://github.com/viggy28/streambed";
    license = lib.licenses.asl20;
    mainProgram = "streambed";
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
  };
}
