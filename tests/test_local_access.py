import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from app import cli
from app.config import Settings


def settings_without_environment() -> Settings:
    with patch.dict(os.environ, {}, clear=True):
        if hasattr(Settings, "model_config"):
            return Settings(_env_file=None)
        return Settings()


class LocalAccessTests(unittest.TestCase):
    def test_settings_default_to_loopback(self) -> None:
        self.assertEqual(settings_without_environment().web_host, "127.0.0.1")

    def test_telegram_token_defaults_to_none(self) -> None:
        self.assertIsNone(settings_without_environment().telegram_bot_token)

    def test_validate_local_host_accepts_loopback(self) -> None:
        validator = getattr(cli, "validate_local_host", None)
        self.assertTrue(callable(validator), "CLI must provide local-host validation")
        for host in ("localhost", "LOCALHOST", "127.0.0.1", "::1"):
            with self.subTest(host=host):
                validator(host)

    def test_validate_local_host_rejects_non_loopback(self) -> None:
        validator = getattr(cli, "validate_local_host", None)
        self.assertTrue(callable(validator), "CLI must provide local-host validation")
        for host in ("0.0.0.0", "192.168.1.10", "example.com", "::ffff:127.0.0.1"):
            with self.subTest(host=host):
                with self.assertRaises(ValueError):
                    validator(host)

    def test_serve_rejects_non_loopback_before_starting_server(self) -> None:
        args = SimpleNamespace(host="0.0.0.0", port=None, reload=False)
        with patch("app.cli.uvicorn.run") as run_server:
            with self.assertRaises(ValueError):
                cli.cmd_serve(args, settings_without_environment())
        run_server.assert_not_called()


if __name__ == "__main__":
    unittest.main()
