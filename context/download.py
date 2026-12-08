import concurrent.futures
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Dict, Iterable, List, Optional, Tuple

import requests

from context.constant import DEFAULT_HEADERS
from context.model import ModelConfig
from context.util import add_red_dot, log


def download_image(
    url: str, dest: Path, *, overwrite: bool, coord: Optional[Tuple[int, int]], dot_radius: int,
) -> bool:
    if dest.exists() and not overwrite:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    resp = requests.get(url, headers=DEFAULT_HEADERS, timeout=20)
    if resp.status_code != 200:
        raise RuntimeError(f"Failed {resp.status_code} for {url}")
    # A failed decode or interrupted download must not leave a cached chart.
    temp = NamedTemporaryFile(dir=dest.parent, suffix=dest.suffix, delete=False)
    path = Path(temp.name)
    try:
        with temp:
            temp.write(resp.content)
        if coord is not None:
            add_red_dot(path, x=coord[0], y=coord[1], radius=dot_radius)
        path.chmod(0o644)
        path.replace(dest)
    finally:
        path.unlink(missing_ok=True)
    return True


def download_model_run(
    model: ModelConfig,
    tasks: Iterable[Tuple[str, str, str]],
    output_dir: Path,
    workers: int = 8,
    overwrite: bool = False,
    dot_radius: int = 5,
) -> List[Path]:
    saved: List[Path] = []
    coord = model.annotate

    def task(item: Tuple[str, str, str]) -> Optional[Path]:
        frame_time, url, run_hour = item
        target = model.dest_path(output_dir, run_hour, frame_time)
        try:
            changed = download_image(url, target, overwrite=overwrite, coord=coord, dot_radius=dot_radius)
            return target if changed else None
        except Exception as exc:
            log(f"[{model.name} {run_hour} {frame_time}] error: {exc}")
            return None

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        for result in pool.map(task, tasks):
            if result:
                saved.append(result)
    return saved


def download_all_models(
    models: Iterable[ModelConfig],
    output_dir: Path,
    workers: int = 8,
    overwrite: bool = False,
) -> Dict[str, List[Path]]:
    output: Dict[str, List[Path]] = {}
    models = list(models)
    pending = models
    for delay in (0, 15, 60):
        if not pending:
            break
        if delay:
            log(f"Retrying {len(pending)} failed forecast manifests in {delay}s")
            time.sleep(delay)
        failed = []
        for model in pending:
            try:
                model.list_forecast_images()
            except (requests.RequestException, ValueError, RuntimeError) as exc:
                log(f"Manifest unavailable for {model.id}: {exc}")
                failed.append(model)
        pending = failed

    for model in pending:
        model.set_cached_plan(None)
    for model_cfg in models:
        model_name = model_cfg.id
        plan = model_cfg.get_cached_plan()
        if not plan:
            log(f"No runs available for {model_name}")
            continue
        log(f"Downloading {model_name} run {plan.run_hour} to {output_dir} (product={plan.product}, max_fh = {int(plan.max_forecast_hour)})")
        output[model_name] = download_model_run(
            model=model_cfg,
            tasks=plan.tasks,
            output_dir=output_dir,
            workers=workers,
            overwrite=overwrite,
        )
        available = sum(
            model_cfg.dest_path(output_dir, run, stamp).is_file() for stamp, _, run in plan.tasks
        )
        if available != len(plan.tasks):
            log(f"Partial chart coverage for {model_name}: {available}/{len(plan.tasks)}")
    return output
