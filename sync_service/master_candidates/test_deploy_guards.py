"""
sync_service/master_candidates/test_deploy_guards.py

Static guards for production-impacting settings that live outside Python:
  * a code deploy must recreate only the API container (recreating typesense
    means a 20-40 min reload of the ~2M-document index);
  * the backfill must not default back to 20 parallel merges, which saturated
    the production database's disk and memory.
"""
import importlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = (ROOT / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8")


def test_deploy_recreates_only_the_api_container():
    assert "docker compose up -d --no-deps --force-recreate xrilic-search-service" in DEPLOY
    assert "--remove-orphans" not in DEPLOY
    # no bare `docker compose up -d --force-recreate` (which would include typesense)
    for line in DEPLOY.splitlines():
        s = line.strip()
        if s.startswith("docker compose up"):
            assert "xrilic-search-service" in s and "--no-deps" in s


def test_deploy_sets_a_modest_backfill_concurrency():
    assert 'echo "MC_BACKFILL_CONCURRENCY=1" >> .env' in DEPLOY


def test_compose_passes_the_same_settings_to_the_container():
    # compose hard-codes these, so the .env written by deploy.yml can't
    # override them: this file, not deploy.yml, decides what runs.
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'MC_BACKFILL_CONCURRENCY: "1"' in compose
    assert 'MC_INGEST_ENABLED:     "false"' in compose
    assert 'echo "MC_INGEST_ENABLED=false" >> .env' in DEPLOY


def test_default_backfill_concurrency_is_modest(monkeypatch):
    monkeypatch.delenv("MC_BACKFILL_CONCURRENCY", raising=False)
    from master_candidates.backfill import config
    try:
        importlib.reload(config)
        assert config.DEFAULT_CONCURRENCY == 5
    finally:
        monkeypatch.undo()
        importlib.reload(config)


def test_nothing_historical_starts_by_itself_after_a_deploy():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    settings = dict(line.split("#")[0].strip().split(":", 1) for line in compose.splitlines()
                    if line.strip().startswith("MC_") and ":" in line)
    settings = {k: v.strip().strip('"') for k, v in settings.items()}
    # Release step 1: the page is read-only and no worker starts. Step 2 changes these two lines together with the compose file.
    assert settings["MC_PIPELINE_READ_ONLY"] == "true"
    assert settings["MC_INDEX_ENABLED"] == settings["MC_BACKFILL_ENABLED"] == settings["MC_HISTORY_ENABLED"] == settings["MC_REINDEX_ENABLED"] == "false"
    assert settings["MC_INDEX_CATCHUP_ENABLED"] == "false"
    assert settings["MC_SYNC_ENABLED"] == settings["MC_JOBS_ENABLED"] == settings["MC_PIPELINE_NIGHTLY_ENABLED"] == "false"
    assert settings["MC_SKIP_UNCHANGED"] == "shadow"
    assert int(settings["MC_BACKFILL_MAX_CONCURRENCY"]) <= 2 and int(settings["MC_BACKFILL_MAX_BATCH_SIZE"]) <= 100 and 0 < int(settings["MC_BACKFILL_MAX_ROWS_PER_RUN"]) <= 1000


def test_this_release_leaves_typesense_as_it_runs_in_production():
    # Memory and health check change in their own later step, not with a code deploy.
    typesense = (ROOT / "docker-compose.yml").read_text(encoding="utf-8").split("\n  typesense:\n", 1)[1]
    assert "memory: 6G" in typesense
    assert "TYPESENSE_CORS_DOMAINS" not in typesense   # taken out on the server on 2026-11-16
    assert 'test: ["CMD-SHELL", "echo > /dev/tcp/localhost/8108 && exit 0 || exit 1"]' in typesense
