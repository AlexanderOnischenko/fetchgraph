"""Execute the native retail batch on SQLite with exact-prompt offline replies."""
from contextlib import closing
from pathlib import Path
import sys
from unittest.mock import patch

from examples.demo_qa import batch
from examples.demo_qa.schema_io import load_schema
from fetchgraph.relational.schema import build_sql_provider_from_schema

from oracles.register import DATA, database

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


if __name__ == "__main__":
    import os
    mode = os.environ.get("LOOP_MODE")
    if mode == "replay":
        from batch_evidence import main
    elif mode == "fixed-planner":
        from fixed_planner_bytes import main
    elif mode == "cache-replay":
        from v3.replay_proxy_cache import main
    else:
        raise ValueError("SQLite comparison requires an offline response tape")
    with closing(database()) as connection:
        def sqlite_provider(data_dir, schema_path, *, enable_semantic=False):
            if Path(data_dir).resolve() != DATA.resolve() or enable_semantic:
                raise ValueError("Unexpected data or provider configuration")
            schema = load_schema(schema_path)
            return build_sql_provider_from_schema(connection, schema), schema

        with patch.object(batch, "build_provider", sqlite_provider):
            main()
