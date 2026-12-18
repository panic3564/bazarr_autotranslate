import os
import subprocess
import sys

import pytest

import main


def _run_startup(tmp_path, overrides=None):
    env = {
        **os.environ,
        "BAZARR_BASE_URL": "http://127.0.0.1:9",
        "BAZARR_API_KEY": "test-key",
        "BASE_LANGUAGES": "en",
        "TO_LANGUAGES": "nl",
        "LOG_DIRECTORY": str(tmp_path),
        "LOG_LEVEL": "INFO",
    }
    env.update(overrides or {})
    return subprocess.run(
        [sys.executable, "main.py"],
        cwd=os.path.dirname(main.__file__),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_startup_banner_is_logged_before_the_connection_check(tmp_path):
    result = _run_startup(tmp_path)

    assert result.returncode == 1
    assert "Starting bazarr_autotranslate 0.5" in result.stdout
    assert "Could not connect to Bazarr" in result.stdout


@pytest.mark.parametrize(
    ("variable", "message"),
    [
        ("RETRY_BACKOFF_SECONDS", "RETRY_BACKOFF_SECONDS must be 0 or greater"),
        ("SHUTDOWN_TIMEOUT_SECONDS", "SHUTDOWN_TIMEOUT_SECONDS must be 0 or greater"),
        ("LOG_BACKUP_COUNT", "LOG_BACKUP_COUNT must be 0 or greater"),
    ],
)
def test_negative_numeric_configuration_exits_with_clear_error(tmp_path, variable, message):
    result = _run_startup(tmp_path, {variable: "-1"})

    assert result.returncode == 1
    assert message in result.stdout
    assert "Could not connect to Bazarr" not in result.stdout
