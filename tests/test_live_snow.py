import unittest
from unittest.mock import Mock, patch

from context import prompt
from context.whistler import fetch_live_snow


class LiveSnowTests(unittest.TestCase):
    def test_report_uses_metric_windows_and_local_time(self):
        html = """<time datetime="2026-12-28T22:08:00+00:00"></time>
        <div class="snow-container">
        <div><p>24hr</p><div class="snowAmount">3<span>in</span></div>
        <div class="snowAmount">7<span>cm</span></div></div>
        <div><p>12hr</p><div class="snowAmount">0 cm</div></div>
        <div><p>48hr</p><div class="snowAmount">—</div></div>
        <div><p>7Days</p><div class="snowAmount">98cm</div></div>
        <div><p>Base</p><div class="snowAmount">199cm</div></div>
        <div><p>Season</p><div class="snowAmount">370cm</div></div></div>"""
        with patch("context.whistler.requests.get", return_value=Mock(text=html)):
            report = fetch_live_snow()
        self.assertEqual(report["cm"], {"24h": 7, "12h": 0, "7d": 98, "base": 199})
        self.assertEqual(report["issued_at"][:10], "2026-12-28")

    def test_router_keeps_history_when_live_source_breaks(self):
        with (
            patch.object(prompt, "fetch_operations", return_value=[]),
            patch.object(prompt, "fetch_sensor_data", return_value={}),
            patch.object(prompt, "fetch_lift_history", return_value=[{"day": "2026-12-27", "snow_report": "19cm"}]),
            patch.object(prompt, "fetch_live_snow", side_effect=[{"cm": {"12h": 5}}, ValueError("bad grid")]),
        ):
            self.assertIn('"12h": 5', prompt.build_router_prompt())
            fallback = prompt.build_router_prompt()
            self.assertIn("19cm", fallback)
            self.assertNotIn("{{LIVE_SNOW}}", fallback)
