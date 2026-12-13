# NixOS virtual-machine test for the streambed module.
#
# The test starts Postgres, Garage and streambed in one machine. It inserts
# rows into Postgres and waits until streambed writes Parquet files to Garage.
# Garage is an S3-compatible object store.
# The query server is off, because it downloads DuckDB extensions from the
# internet and the test machine has no internet access.
{
  self,
  testers,
  writeText,
}:

let
  # Fixed test credentials in the format that Garage requires.
  accessKey = "GK31c2f218a2e44f485b94239e";
  secretKey = "b892c0665f0ada8a4755dae98baa3b133590e11dae3bcc1f9d769d67f16c3835";
  rpcSecret = "4425f5c26c5e11581d3223904324dcb5b5d5dfb14e5e7f35e38c595424f5f1e6";
in

testers.runNixOSTest {
  name = "streambed-module";

  nodes.machine =
    { pkgs, ... }:
    {
      imports = [ self.nixosModules.default ];

      virtualisation.memorySize = 2048;

      services.postgresql = {
        enable = true;
        enableTCPIP = true;
        settings = {
          wal_level = "logical";
          max_replication_slots = 4;
          max_wal_senders = 4;
        };
        authentication = ''
          host all         all 127.0.0.1/32 trust
          host replication all 127.0.0.1/32 trust
        '';
        initialScript = writeText "init.sql" ''
          CREATE TABLE orders (id bigint PRIMARY KEY, item text NOT NULL);
        '';
      };

      services.garage = {
        enable = true;
        package = pkgs.garage_2;
        settings = {
          replication_factor = 1;
          db_engine = "sqlite";
          rpc_bind_addr = "127.0.0.1:3901";
          rpc_public_addr = "127.0.0.1:3901";
          rpc_secret = "${rpcSecret}";
          s3_api = {
            api_bind_addr = "127.0.0.1:9000";
            s3_region = "us-east-1";
          };
        };
      };

      environment.systemPackages = [ pkgs.awscli2 ];
      environment.variables = {
        AWS_ACCESS_KEY_ID = accessKey;
        AWS_SECRET_ACCESS_KEY = secretKey;
        AWS_DEFAULT_REGION = "us-east-1";
        AWS_ENDPOINT_URL = "http://127.0.0.1:9000";
      };

      services.streambed = {
        enable = true;
        settings = {
          S3_BUCKET = "streambed";
          S3_PREFIX = "test";
          S3_ENDPOINT = "http://127.0.0.1:9000";
          FLUSH_INTERVAL_SEC = 1;
          INCLUDE_TABLES = [ "public.orders" ];
        };
        environmentFile = writeText "streambed.env" ''
          STREAMBED_SOURCE_URL=postgres://postgres@127.0.0.1:5432/postgres
          AWS_ACCESS_KEY_ID=${accessKey}
          AWS_SECRET_ACCESS_KEY=${secretKey}
        '';
      };

      # Start streambed by hand, after the bucket exists.
      systemd.services.streambed.wantedBy = pkgs.lib.mkForce [ ];
    };

  testScript = ''
    machine.wait_for_unit("postgresql.target")
    machine.wait_for_unit("garage.service")
    machine.wait_for_open_port(5432)
    machine.wait_for_open_port(9000)

    # Give the single Garage node its storage layout, then make the bucket.
    machine.succeed("garage layout assign -z dc1 -c 1G $(garage node id -q | cut -d@ -f1)")
    machine.succeed("garage layout apply --version 1")
    machine.succeed("garage key import --yes -n streambed ${accessKey} ${secretKey}")
    machine.succeed("garage bucket create streambed")
    machine.succeed("garage bucket allow --read --write --owner streambed --key streambed")

    machine.succeed("streambed --version")
    machine.systemctl("start streambed.service")
    machine.wait_for_unit("streambed.service")

    machine.succeed(
        "sudo -u postgres psql -c \"INSERT INTO orders SELECT i, 'item-' || i FROM generate_series(1, 100) AS i\""
    )

    machine.wait_until_succeeds("aws s3 ls --recursive s3://streambed/test | grep '\\.parquet$'", timeout=120)
    machine.wait_until_succeeds("aws s3 ls --recursive s3://streambed/test | grep '\\.metadata\\.json$'", timeout=60)

    # The state file is in the state directory and belongs to the service user.
    machine.succeed("test \"$(stat -c %U /var/lib/streambed/state.db)\" = streambed")

    # Streambed stops cleanly and starts again from the saved position.
    machine.systemctl("restart streambed.service")
    machine.wait_for_unit("streambed.service")
    machine.succeed("systemctl is-active streambed.service")
  '';
}
