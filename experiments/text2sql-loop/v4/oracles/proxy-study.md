## Independent paired execution

The existing proxy application supports a process-wide runtime setting `LLM_CACHE_ENABLED=false`. In llm-proxy revision `39cebc80801d528ec915ece82eb4c00c2ab68c00`, `OpenAIChatProvider.complete` uses `SQLiteCache.aget_or_set`. When disabled, this method calls the upstream factory directly before cache lookup, in-flight deduplication or miss logging. A missing “[CACHE MISS]” message is expected. Source settings, the native container entrypoint and the installed Compose CLI were inspected. No proxy was started and no model request was made in this assessment.

Use the existing `experiments/text2sql-loop/batch_evidence.py` with `LOOP_MODE=replay` and a frozen tape for an offline pair. Running the two trees with independent `LOOP_MODE=record` files and the same freshly generating proxy permits a fresh pair. The V4 diagnostic recovery helper explicitly requires localhost port 8002 at this revision. To use a study port, a study-specific caller must accept and check that exact private endpoint. A single successful offline replay or recovery case is outside the new full-pair metric.

A private Compose file can reuse the current container image and runtime profile, override just the cache and filesystem settings, and expose a distinct loopback port. The deployed image identifier observed on this host is `sha256:928ae6dd53399109e4c4e22285cd08bf4aeb55136761b48707eac0eb80bf97e5`. Use the running container identity at study start. The port below is an example. Check availability before execution. The port inside the image remains 8002.

```yaml
services:
  study-proxy:
    image: ${PROXY_IMAGE_ID:?}
    pull_policy: never
    env_file:
      - ${PROXY_COMPOSE_PROFILE:?}
      - ${PROXY_RUNTIME_PROFILE:?}
    environment:
      LLM_CACHE_ENABLED: "false"
      LLM_CACHE_PATH: /tmp/study-cache.sqlite
      LOG_FILE_PATH: /tmp/study-errors.log
      LLM_HOST: 0.0.0.0
      LLM_PORT: "8002"
    ports:
      - "127.0.0.1:${STUDY_PORT:?}:8002"
```

Assign the Compose and runtime paths to the existing source profile `ollama.env` and `ollama.llm.env` using the profile CLI's `paths compose_env ollama` and `paths runtime_env ollama`. Export `PROXY_IMAGE_ID`, `PROXY_COMPOSE_PROFILE`, `PROXY_RUNTIME_PROFILE` and `STUDY_PORT`. The isolated project has its own default network. The inspected upstream is an IP address. If the transport requires a proxy reached through existing Docker DNS, verify routing separately. Keep private upstream coordinates and credentials out of study reports.

```bash
docker inspect --format '{{.Image}}' llm-proxy-ollama-llm-1
docker compose -p fetchgraph-v4-pair -f "$STUDY_COMPOSE" config --quiet
docker compose -p fetchgraph-v4-pair -f "$STUDY_COMPOSE" up -d --no-build --pull never
docker compose -p fetchgraph-v4-pair -f "$STUDY_COMPOSE" exec -T study-proxy python -c 'from llm.config.settings import get_settings; assert get_settings().llm_cache_enabled is False; print("cache disabled")'
curl --fail --silent "http://127.0.0.1:$STUDY_PORT/health"
docker compose -p fetchgraph-v4-pair -f "$STUDY_COMPOSE" down
```

Keep the same alias, upstream, transport, sampling, retry policy and dataset across both arms and use an independent native result directory and tape per arm. Provenance requires verifying the actual pinned image's runtime behavior and attributing each returned envelope. Local cache disablement establishes no fact about caching, retries or the model weight digest inside the upstream server.
