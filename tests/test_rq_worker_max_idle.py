"""Tests for DOCLING_SERVE_ENG_RQ_WORKER_MAX_IDLE_TIME."""

import os
import subprocess
import sys
import time
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from redis import Redis
from rq import Queue

from docling_jobkit.convert.manager import DoclingConverterManagerConfig
from docling_jobkit.orchestrators.rq.orchestrator import (
    RQOrchestrator,
    RQOrchestratorConfig,
)

from docling_serve import logging_config, rq_worker_instrumented
from docling_serve.__main__ import rq_worker
from docling_serve.rq_worker_instrumented import InstrumentedRQWorker
from docling_serve.settings import DoclingServeSettings, docling_serve_settings

REDIS_URL = "redis://localhost:6379/"


def test_max_idle_time_defaults_to_none():
    settings = DoclingServeSettings(eng_rq_redis_url=REDIS_URL)

    assert settings.eng_rq_worker_max_idle_time is None


def test_max_idle_time_is_loaded_from_env(monkeypatch):
    monkeypatch.setenv("DOCLING_SERVE_ENG_RQ_WORKER_MAX_IDLE_TIME", "300")

    settings = DoclingServeSettings(eng_rq_redis_url=REDIS_URL)

    assert settings.eng_rq_worker_max_idle_time == 300


@pytest.mark.parametrize("value", [0, -1])
def test_max_idle_time_rejects_non_positive_values(value):
    with pytest.raises(ValidationError, match="eng_rq_worker_max_idle_time"):
        DoclingServeSettings(
            eng_rq_redis_url=REDIS_URL, eng_rq_worker_max_idle_time=value
        )


@pytest.mark.parametrize("max_idle_time", [None, 30])
def test_rq_worker_passes_max_idle_time_to_work(monkeypatch, max_idle_time):
    captured: dict[str, object] = {}

    class _Worker:
        name = "test-worker"

        def __init__(self, *_args, **_kwargs):
            pass

        def work(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(
        docling_serve_settings, "eng_rq_worker_max_idle_time", max_idle_time
    )
    monkeypatch.setattr(logging_config, "setup_logging", lambda **_kwargs: None)
    monkeypatch.setattr(
        RQOrchestrator, "make_rq_queue", lambda _config: (MagicMock(), MagicMock())
    )
    monkeypatch.setattr(rq_worker_instrumented, "InstrumentedRQWorker", _Worker)

    rq_worker()

    assert captured == {"max_idle_time": max_idle_time}


@pytest.fixture
def rq_queue():
    redis_url = os.environ.get("TEST_REDIS_URL")
    if redis_url is None:
        pytest.skip("Set TEST_REDIS_URL to run real Redis worker tests")
    with Redis.from_url(redis_url) as connection:
        connection.ping()
        queue = Queue(name=f"max-idle-{uuid4().hex}", connection=connection)
        yield queue, redis_url
        queue.delete(delete_jobs=True)


def test_worker_returns_after_idle_window_on_empty_queue(rq_queue, tmp_path):
    queue, redis_url = rq_queue
    worker = InstrumentedRQWorker(
        [queue],
        connection=queue.connection,
        orchestrator_config=RQOrchestratorConfig(redis_url=redis_url),
        cm_config=DoclingConverterManagerConfig(),
        scratch_dir=tmp_path,
    )

    started = time.monotonic()
    worked = worker.work(max_idle_time=1)
    elapsed = time.monotonic() - started

    assert worked is False
    assert 1 <= elapsed < 10


def test_worker_cli_exits_zero_after_idle_window(rq_queue):
    queue, redis_url = rq_queue
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("OTEL_", "DOCLING_SERVE_"))
    }
    env.update(
        DOCLING_SERVE_ENG_RQ_REDIS_URL=redis_url,
        DOCLING_SERVE_ENG_RQ_QUEUE_NAME=queue.name,
        DOCLING_SERVE_ENG_RQ_WORKER_MAX_IDLE_TIME="1",
        DOCLING_SERVE_OTEL_ENABLE_TRACES="false",
        DOCLING_SERVE_OTEL_ENABLE_METRICS="false",
    )

    process = subprocess.run(
        [sys.executable, "-m", "docling_serve", "rq-worker"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert process.returncode == 0, process.stdout + process.stderr
