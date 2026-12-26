import json
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from context import archive
from context.constant import TIME_ZONE
from context.whistler import parse_operations


class ArchiveTests(unittest.TestCase):
    def test_operations_are_compact_deduplicated_and_date_scoped(self):
        now = datetime(2026, 12, 26, 10, tzinfo=TIME_ZONE)
        html = '<div class="filter-btn active" data-source="live">Filter</div><div id="tweets-container">'
        for age, text in [("1 hour ago", "Peak <b>open</b>"), ("2 hours ago", "Peak open"),
                          ("11 hours ago", "Hold"), ("1 day ago", "Closed")]:
            html += f'<div class="messageStampTweets">{age}</div><div class="messageTextTweets">{text}</div>'
        html += "</div>"
        self.assertEqual(parse_operations(html, "live", now), ["1 hour ago: Peak open"])
        with self.assertRaises(ValueError):
            parse_operations(html, "2026-12-25", now)
        dated = html.replace('source="live"', 'source="2026-12-25"')
        self.assertEqual(parse_operations(dated, "2026-12-25", now), ["Peak open", "Hold", "Closed"])

    def test_review_matches_both_leads_and_preserves_all_original_versions(self):
        with TemporaryDirectory() as temp:
            out = Path(temp)
            root = out / "archive"
            for day, hour in [(30, 10), (31, 10), (31, 16)]:
                issued = datetime(2026, 12, day, hour, tzinfo=TIME_ZONE)
                archive.archive_report(out, issued, {"en": "<p>Wind</p><script>bad()</script>", "zh": "风"})
            target = date(2027, 1, 1)
            archive.archive_report(out, issued, {"en": "Changed", "zh": "改"})
            forecasts = archive.forecasts_for_day(root, target)
            self.assertEqual(forecasts["20261231-160000"]["forecast"], "Wind")
            self.assertEqual([f["lead_days"] for f in forecasts.values()], [1, 2])
            self.assertNotIn("20261231-100000", forecasts)
            data = archive.archive_json(root)
            self.assertEqual(json.loads(data)["daily"], ["20261231-160000", "20261230-100000"])
            self.assertEqual(len(json.loads(data)["reports"]), 3)
            self.assertNotIn("<", data)
            page = out / "index.html"
            page.write_text(f'<script type="application/json" id="archive-data">{data}</script>')
            with (
                patch.object(archive, "fetch_lift_history", return_value=[{"day": "2027-01-01"}]),
                patch.object(archive, "fetch_operations", return_value=["Wind hold"]) as feed,
                patch.object(archive, "summarize_day", return_value={"observed": {"en": "Wind", "zh": "风"}}) as model,
            ):
                archive.review_day(out, target)
                archive.review_day(out, target)
                self.assertIn("2027-01-01", page.read_text())
                feed.assert_called_once_with("2027-01-01")
                model.assert_awaited_once()
                self.assertEqual(model.await_args.args[2], forecasts)
