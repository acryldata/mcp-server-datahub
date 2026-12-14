"""The CLI entry points log a deprecation notice on startup."""

import logging
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from mcp_server_datahub import __main__ as entry


@pytest.mark.parametrize(
    ("command", "app_factory"),
    [(entry.main, "create_local_app"), (entry.http_main, "create_http_app")],
)
def test_startup_logs_deprecation_warning(
    command: object,
    app_factory: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = MagicMock()
    monkeypatch.setattr(entry, app_factory, lambda: app)

    with caplog.at_level(logging.WARNING, logger=entry.logger.name):
        result = CliRunner().invoke(command, [])  # type: ignore[arg-type]

    assert result.exit_code == 0, result.output
    app.run.assert_called_once()
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any(r.getMessage() == entry.DEPRECATION_MESSAGE for r in warnings)
    assert entry.DEPRECATION_DOCS_URL in entry.DEPRECATION_MESSAGE
