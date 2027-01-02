{
  mkShell,
  streambed,
  gopls,
  gotools,
  delve,
  postgresql,
}:

mkShell {
  # Take the Go toolchain and the C/C++ toolchain from the package, so the
  # shell and the package always build with the same versions.
  inputsFrom = [ streambed ];

  packages = [
    gopls
    gotools
    delve
    postgresql # psql, to connect to the query server
  ];

  env.CGO_ENABLED = 1;
}
