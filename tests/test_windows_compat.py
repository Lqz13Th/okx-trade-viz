"""Protect platform-specific startup and rendering behavior."""

from __future__ import annotations

import os
import unittest

from okx_trade_viz import style


class WindowsCompatibilityTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "Windows font fallback contract")
    def test_windows_font_fallback_preserves_requested_size(self) -> None:
        regular = style._font(105)
        bold = style._font(105, bold=True)
        self.assertEqual(getattr(regular, "size", None), 105)
        self.assertEqual(getattr(bold, "size", None), 105)


if __name__ == "__main__":
    unittest.main()
