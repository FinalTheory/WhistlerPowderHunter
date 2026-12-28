import json
import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from context import archive
from context.constant import TIME_ZONE
from context.inventory import sanitize_synopsis
from context.whistler import parse_operations


class ArchiveTests(unittest.TestCase):
    def test_snow_table_preserves_cell_boundaries_and_strips_unsafe_markup(self):
        fragment = (
            '<table onclick="bad()"><thead><tr><th>时段</th><th>降雪</th></tr></thead>'
            '<tbody><tr><td>周一08:00</td><td style="color:red">0–3厘米<script>bad()</script></td>'
            '</tr></tbody></table>'
        )
        clean = sanitize_synopsis(fragment)
        self.assertIn("<td>周一08:00</td><td>0–3厘米</td>", clean)
        self.assertIn("<thead><tr><th>时段</th><th>降雪</th></tr></thead>", clean)
        self.assertNotIn("bad()", clean)
        self.assertNotIn("style=", clean)
        self.assertEqual(sanitize_synopsis(clean), clean)

    def test_two_week_window_crosses_year_and_excludes_expired_reviews(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            today = date(2027, 1, 7)
            for key in ("20261224-160000", "20261225-100000", "20270107-100000"):
                archive.write_json(root / f"{key}.json", {"en": "Snow", "zh": "雪"})
            for day in ("2026-12-24", "2026-12-26"):
                archive.write_json(root / f"review-{day}.json", {
                    "observed": {}, "20261224-160000": {}, "20261225-100000": {},
                })
            data = json.loads(archive.archive_json(root, today))
            self.assertEqual(data["daily"], ["20270107-100000", "20261225-100000"])
            self.assertEqual(list(data["reviews"]), ["2026-12-26"])
            self.assertNotIn("20261224-160000", data["reviews"]["2026-12-26"])
            archive.prune_archive(root, today)
            self.assertEqual(archive.report_ids(root), data["daily"])
            self.assertFalse((root / "review-2026-12-24.json").exists())
            self.assertTrue((root / "review-2026-12-26.json").exists())

    def test_timestamped_bulletins_use_whistler_day_and_latest_duplicate(self):
        now = datetime(2026, 12, 28, 10, tzinfo=TIME_ZONE)
        html = "".join(
            f'<div class="bulletin-row"><h3><time datetime="{stamp}+00:00"></time></h3>'
            f'<div>Peak <b>{status}</b></div></div>'
            for stamp, status in [
                ("2026-12-28T01:00:00", "open"),
                ("2026-12-28T02:00:00", "open"),
                ("2026-12-28T16:00:00", "delayed"),
            ]
        )
        self.assertEqual(parse_operations(html, "2026-12-27", now), ["19:00: Peak open"])
        self.assertEqual(parse_operations(html, "live", now), ["09:00: Peak delayed"])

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
                archive.archive_report(out, issued, {"en": "<p>Wind</p><script>bad()</script>", "zh": "风"}, [])
            target = date(2027, 1, 1)
            archive.archive_report(out, issued, {"en": "Changed", "zh": "改"}, [])
            forecasts = archive.forecasts_for_day(root, target)
            self.assertEqual(forecasts["20261231-160000"]["forecast"], "Wind")
            self.assertEqual([f["lead_days"] for f in forecasts.values()], [1, 2])
            self.assertNotIn("20261231-100000", forecasts)
            data = archive.archive_json(root, target)
            self.assertEqual(json.loads(data)["daily"], ["20261231-160000", "20261230-100000"])
            self.assertEqual(len(json.loads(data)["reports"]), 2)
            self.assertEqual(len(archive.report_ids(root)), 3)
            self.assertNotIn("<", data)
            page = out / "index.html"
            page.write_text(f'<script type="application/json" id="archive-data">{data}</script>')
            with (
                patch.object(archive, "datetime", wraps=datetime) as clock,
                patch.object(archive, "fetch_lift_history", return_value=[{"day": "2027-01-01"}]),
                patch.object(archive, "fetch_operations", return_value=["Wind hold"]) as feed,
                patch.object(archive, "summarize_day", return_value={"observed": {"en": "Wind", "zh": "风"}, "20261231-160000": {"en": "Match", "zh": "符合"}}) as model,
            ):
                clock.now.return_value = datetime(2027, 1, 2, 10, tzinfo=TIME_ZONE)
                archive.review_day(out, target)
                archive.review_day(out, target)
                self.assertIn("2027-01-01", page.read_text())
                api = json.loads((out / "api/forecast.json").read_text())
                self.assertEqual(api["version"], 1)
                self.assertEqual([report["id"] for report in api["reports"]], list(forecasts))
                latest = api["reports"][0]
                self.assertEqual(latest["summary_text"]["en"], "Wind")
                self.assertEqual(latest["reviews"]["2027-01-01"]["comparison"]["zh"], "符合")
                self.assertEqual(api["reports"][1]["reviews"], {})
                feed.assert_called_once_with("2027-01-01")
                model.assert_awaited_once()
                self.assertEqual(model.await_args.args[2], forecasts)
