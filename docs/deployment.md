# Deploy Streambed

The Docker image is the recommended deployment artifact. Pin a version tag in
production; `latest` follows the newest stable release. Images currently target
Linux `amd64`.

## Configuration

Create `/etc/streambed/streambed.env` on the host:

```dotenv
STREAMBED_SOURCE_URL=postgres://streambed:password@postgres.example.com:5432/app
STREAMBED_S3_BUCKET=analytics
STREAMBED_S3_PREFIX=streambed
STREAMBED_S3_REGION=us-east-1
STREAMBED_QUERY_ADDR=:5433
AWS_ACCESS_KEY_ID=replace-me
AWS_SECRET_ACCESS_KEY=replace-me
```

Restrict the file because it contains credentials:

```bash
sudo chmod 600 /etc/streambed/streambed.env
```

Streambed runs as UID `10001`. A named Docker volume preserves the SQLite state
and default DuckLake catalog with the correct ownership:

```bash
docker volume create streambed-state
docker run -d \
  --name streambed \
  --restart unless-stopped \
  --env-file /etc/streambed/streambed.env \
  --volume streambed-state:/var/lib/streambed \
  --publish 5433:5433 \
  ghcr.io/viggy28/streambed:v0.3.0 sync
```

Replace `v0.3.0` with the release being deployed. When using a host directory
instead of a named volume, make it writable by UID `10001` first.

## systemd-managed VM

systemd can supervise the same Docker image. Do not also set Docker's
`--restart` policy in this setup; systemd owns restarts.

```ini
# /etc/systemd/system/streambed.service
[Unit]
Description=Streambed Postgres-to-Iceberg CDC
Requires=docker.service
After=docker.service network-online.target
Wants=network-online.target

[Service]
ExecStartPre=-/usr/bin/docker rm streambed
ExecStart=/usr/bin/docker run --rm --name streambed \
  --env-file /etc/streambed/streambed.env \
  --volume streambed-state:/var/lib/streambed \
  --publish 5433:5433 \
  ghcr.io/viggy28/streambed:v0.3.0 sync
ExecStop=/usr/bin/docker stop --time 30 streambed
Restart=always
RestartSec=5
TimeoutStopSec=45

[Install]
WantedBy=multi-user.target
```

After replacing the version with the desired release:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now streambed
sudo systemctl status streambed
```

## NixOS

The repository is a Nix flake. The flake supplies a `streambed` package and a
NixOS module that runs Streambed as a native systemd service, without Docker.

Add the flake as an input and import the module:

```nix
{
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  inputs.streambed.url = "github:viggy28/streambed";

  outputs = { nixpkgs, streambed, ... }: {
    nixosConfigurations.myhost = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      modules = [
        streambed.nixosModules.default
        {
          services.streambed = {
            enable = true;
            # Each attribute becomes a STREAMBED_* environment variable.
            settings = {
              S3_BUCKET = "analytics";
              S3_PREFIX = "streambed";
              S3_REGION = "us-east-1";
              QUERY_ADDR = ":5433";
            };
            # Secrets: STREAMBED_SOURCE_URL, AWS_ACCESS_KEY_ID and
            # AWS_SECRET_ACCESS_KEY. systemd reads this file at service
            # start, so the secrets do not go into the Nix store.
            environmentFile = "/run/secrets/streambed.env";
            openFirewallPorts = [ 5433 ];
          };
        }
      ];
    };
  };
}
```

The service runs as the `streambed` user and keeps the SQLite state and the
default DuckLake catalog in `/var/lib/streambed`. Set
`services.streambed.command = "query"` to run only the query server.

The query server downloads DuckDB extensions on first start, so the host needs
outbound HTTPS access when `QUERY_ADDR` is set.

To run the binary without installing it, or to get a development shell with
the same Go toolchain that the package uses:

```bash
nix run github:viggy28/streambed -- --help
nix develop
```
