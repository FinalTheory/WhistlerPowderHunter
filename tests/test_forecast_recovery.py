import argparse
import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import call, patch

import requests

import main
from context import inventory, pipeline
from context.download import download_all_models
from context.model import PivotalWeatherModel, RunPlan


class ForecastRecoveryTests(unittest.TestCase):
    def test_proxy_failure_retries_only_failed_sources_and_excludes_stale_files(self):
        missing = PivotalWeatherModel("rdps", "700wh", "ca_w")
        working = PivotalWeatherModel("gfs", "700wh", "ca_w")
        stamp = "2026120812"
        working.set_cached_plan(RunPlan(stamp, [(stamp, "url", stamp)], working.product_dir, 0))
        with (
            TemporaryDirectory() as directory,
            patch.object(missing, "fetch_runs_beta", side_effect=requests.ConnectionError("refused")) as fetch,
            patch("context.download.time.sleep") as sleep,
            patch.object(inventory, "MODELS", [missing, working]),
        ):
            root = Path(directory)
            for model, run in [(missing, "2026120806"), (working, stamp)]:
                image = model.dest_path(root, run, stamp)
                image.parent.mkdir(parents=True)
                image.touch()
            download_all_models([missing, working], root, workers=1, overwrite=False)
            self.assertEqual(sleep.call_args_list, [call(15), call(60)])
            self.assertEqual(missing.select(root, datetime.now(timezone.utc)), [])
            self.assertEqual(fetch.call_count, 3)
            self.assertIsNone(inventory.build_model_payload(missing, root))
            self.assertEqual(list(inventory.build_data_inventory(root)), ["gfs"])

    def test_mismatched_model_is_rejected(self):
        model = PivotalWeatherModel("nam", "700wh", "ca_w")
        layer = {"server": "m4o", "src": "maps/models/gfs/2026120812/000/700wh.ca_w.png"}
        with self.assertRaisesRegex(ValueError, "Unexpected source"):
            model._iter_forecast_tasks({
                "date": "2026120812", "forecasts": {"0": {"available": True, "layers": [layer]}},
            })

    def test_debug_dump_preserves_the_published_page(self):
        with (
            TemporaryDirectory() as directory,
            patch.object(pipeline, "download_all_models"),
            patch.object(pipeline, "build_groups_payload", return_value=[{}]),
            patch.object(pipeline, "call_chatgpt_analysis", return_value=({}, False, {})),
        ):
            out = Path(directory)
            page = out / "index.html"
            page.write_text("previous forecast")
            pipeline.run_analysis(argparse.Namespace(out=out, workers=1, no_gpt=True))
            self.assertEqual(page.read_text(), "previous forecast")

    def test_failed_morning_keeps_afternoon_fallback(self):
        args = argparse.Namespace(debug=False, wait=False, no_gpt=True)
        with (
            patch.object(main, "parse_args", return_value=args),
            patch.object(main, "run_analysis", side_effect=RuntimeError("outage")) as run,
            patch.object(main, "log"),
            patch.object(main.time, "sleep") as sleep,
            patch.object(main, "seconds_until_next_run", side_effect=KeyboardInterrupt) as schedule,
            self.assertRaises(KeyboardInterrupt),
        ):
            main.main()
        self.assertEqual(run.call_count, 3)
        self.assertEqual(sleep.call_args_list, [call(300), call(900)])
        schedule.assert_called_once_with(True)
