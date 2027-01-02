self:
{
  config,
  lib,
  pkgs,
  ...
}:

let
  cfg = config.services.streambed;

  settingValue =
    with lib.types;
    nullOr (oneOf [
      str
      int
      bool
      (listOf str)
    ]);

  toEnvValue =
    value:
    if lib.isList value then
      lib.concatStringsSep "," value
    else if lib.isBool value then
      lib.boolToString value
    else
      toString value;

  environment = lib.mapAttrs' (
    name: value: lib.nameValuePair "STREAMBED_${name}" (toEnvValue value)
  ) (lib.filterAttrs (_: value: value != null) cfg.settings);
in
{
  options.services.streambed = {
    enable = lib.mkEnableOption "Streambed, a Postgres-to-Iceberg CDC engine";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.streambed;
      defaultText = lib.literalExpression "streambed.packages.\${system}.streambed";
      description = "The streambed package to run.";
    };

    command = lib.mkOption {
      type = lib.types.enum [
        "sync"
        "query"
      ];
      default = "sync";
      description = ''
        The streambed subcommand to run. `sync` streams changes from Postgres
        to object storage. `query` runs only the query server.
      '';
    };

    settings = lib.mkOption {
      description = ''
        Streambed configuration. Each attribute becomes one environment
        variable with the prefix `STREAMBED_`. For example, `S3_BUCKET`
        becomes `STREAMBED_S3_BUCKET`. A list becomes a comma-separated string.
        An attribute with the value `null` is not set.

        These values go into the world-readable Nix store. Put secrets in
        {option}`services.streambed.environmentFile`.
      '';
      default = { };
      example = lib.literalExpression ''
        {
          S3_BUCKET = "analytics";
          S3_PREFIX = "streambed";
          S3_REGION = "us-east-1";
          INCLUDE_TABLES = [ "public.orders" "public.users" ];
        }
      '';
      type = lib.types.submodule {
        freeformType = lib.types.attrsOf settingValue;

        options = {
          STATE_PATH = lib.mkOption {
            type = lib.types.str;
            default = "/var/lib/streambed/state.db";
            description = "Path of the SQLite state file.";
          };

          DUCKLAKE_CATALOG = lib.mkOption {
            type = lib.types.str;
            default = "/var/lib/streambed/ducklake-catalog.duckdb";
            description = "Path of the DuckLake catalog. Used only when `TARGET_FORMAT` is `ducklake`.";
          };

          QUERY_ADDR = lib.mkOption {
            type = lib.types.nullOr lib.types.str;
            default = null;
            example = ":5433";
            description = ''
              Listen address of the PostgreSQL-wire query server. With the
              `sync` command, `null` disables the query server. With the
              `query` command, `null` selects the streambed default (`:5433`).

              The query server downloads DuckDB extensions from the internet
              on first start, so the host must have outbound HTTPS access.
            '';
          };
        };
      };
    };

    environmentFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      example = "/run/secrets/streambed.env";
      description = ''
        Path of a file with secret environment variables, in the systemd
        `EnvironmentFile` format. systemd reads the file at service start, so
        the contents do not go into the Nix store. Typical contents:

        ```
        STREAMBED_SOURCE_URL=postgres://user:password@db.example.com:5432/app
        AWS_ACCESS_KEY_ID=...
        AWS_SECRET_ACCESS_KEY=...
        ```
      '';
    };

    extraArgs = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "--flush-interval=5s" ];
      description = "More command-line arguments for the streambed subcommand.";
    };

    openFirewallPorts = lib.mkOption {
      type = lib.types.listOf lib.types.port;
      default = [ ];
      example = [ 5433 ];
      description = "TCP ports to open in the firewall, for example the query server port.";
    };

    user = lib.mkOption {
      type = lib.types.str;
      default = "streambed";
      description = "User account that runs streambed.";
    };

    group = lib.mkOption {
      type = lib.types.str;
      default = "streambed";
      description = "Group that runs streambed.";
    };
  };

  config = lib.mkIf cfg.enable {
    users.users = lib.mkIf (cfg.user == "streambed") {
      streambed = {
        isSystemUser = true;
        group = cfg.group;
        home = "/var/lib/streambed";
      };
    };

    users.groups = lib.mkIf (cfg.group == "streambed") { streambed = { }; };

    networking.firewall.allowedTCPPorts = cfg.openFirewallPorts;

    # Put the CLI on the system path for the operator subcommands, such as
    # `streambed cleanup` and `streambed resync`.
    environment.systemPackages = [ cfg.package ];

    systemd.services.streambed = {
      description = "Streambed Postgres-to-Iceberg CDC";
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ];
      after = [ "network-online.target" ];

      environment = environment // {
        # DuckDB keeps downloaded extensions in $HOME/.duckdb/extensions.
        HOME = "/var/lib/streambed";
      };

      serviceConfig = {
        ExecStart = lib.escapeShellArgs (
          [
            (lib.getExe cfg.package)
            cfg.command
          ]
          ++ cfg.extraArgs
        );
        EnvironmentFile = lib.optional (cfg.environmentFile != null) cfg.environmentFile;

        User = cfg.user;
        Group = cfg.group;
        StateDirectory = "streambed";
        StateDirectoryMode = "0750";
        WorkingDirectory = "/var/lib/streambed";

        Restart = "always";
        RestartSec = 5;
        # Streambed flushes its buffers on SIGTERM. Give it time to finish.
        TimeoutStopSec = 45;

        # Hardening
        CapabilityBoundingSet = "";
        LockPersonality = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectSystem = "strict";
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        UMask = "0027";
      };
    };
  };
}
