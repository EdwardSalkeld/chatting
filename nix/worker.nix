{
  lib,
  python314,
  poppler-utils,
  symlinkJoin,
  writeShellApplication,
  src ? ../.,
  version ? (builtins.fromTOML (builtins.readFile ../pyproject.toml)).project.version,
}:
let
  worker = writeShellApplication {
    name = "chatting-worker";
    runtimeInputs = [
      python314
      poppler-utils
    ];
    text = ''
      export PYTHONPATH=${src}''${PYTHONPATH:+:$PYTHONPATH}
      exec python -m app.worker.main "$@"
    '';
    derivationArgs = {
      inherit version;
      postCheck = ''
        export PYTHONPYCACHEPREFIX="$TMPDIR/pycache"
        ${python314}/bin/python -m compileall -q ${src}/app
        "$target" --help > /dev/null
      '';
      meta = {
        description = "Chatting task executor with its Python runtime";
        mainProgram = "chatting-worker";
        platforms = lib.platforms.linux;
      };
    };
  };
  operatorCommands = {
    chatting-work-items = "app.main_work_items";
    chatting-token-usage = "app.main_token_usage";
    chatting-db-maintenance = "app.main_db_maintenance";
  };
  operatorPackages = lib.mapAttrsToList (
    name: module:
    writeShellApplication {
      inherit name;
      runtimeInputs = [ python314 ];
      text = ''
        export PYTHONPATH=${src}''${PYTHONPATH:+:$PYTHONPATH}
        exec python -P -m ${module} "$@"
      '';
    }
  ) operatorCommands;
in
symlinkJoin {
  name = "chatting-worker-${version}";
  paths = [ worker ] ++ operatorPackages;
  meta = worker.meta;
}
