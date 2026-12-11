import unittest
from unittest.mock import patch

from tests.e2e.servers import missing_service


def test_missing_service_skips_locally() -> None:
    with (
        patch.dict("os.environ", {}, clear=True),
        unittest.TestCase().assertRaises(unittest.SkipTest),
    ):
        missing_service(unittest.TestCase(), "missing")


def test_missing_service_fails_when_required() -> None:
    with patch.dict("os.environ", {"CHATTING_E2E_REQUIRE_SERVICES": "1"}):
        with unittest.TestCase().assertRaisesRegex(AssertionError, "missing"):
            missing_service(unittest.TestCase(), "missing")
