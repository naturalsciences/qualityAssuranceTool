"""Make sure resource files (e.g. the water GeoPackages) exist, downloading them if needed.

Meant for a resources folder that is mounted as a Docker volume: files that are
already there are used as is, missing files are downloaded into it once.

    ensure_file(Path("resources/water_nl_krw.gpkg"), url, layer="krw_waterbodies_4326")

Safe when several containers start at the same time on the same volume: each
download goes to its own temporary file in the target folder, is checked, and
is then moved into place in one step (os.replace), so a half-written or broken
file never appears under the final name.
"""

import logging
import os
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pyogrio
import requests

log = logging.getLogger(__name__)


def ensure_file(path: Path, url: str | None, layer: str | None = None,
                timeout_s: float = 300, force: bool = False) -> Path:
    """Return path; download url to it first if it is missing (or force=True).

    If layer is given, the downloaded file must be readable by GDAL and contain
    that layer; otherwise it is discarded (protects against HTML error pages).
    """
    path = Path(path)
    if path.exists() and not force:
        return path
    if not url:
        raise FileNotFoundError(f"{path} is missing and no download url is configured")
    existing = next(p for p in [path.parent, *path.parent.parents] if p.exists())
    if not os.access(existing, os.W_OK):
        raise PermissionError(
            f"{path} is missing and {path.parent} is not writable. Mount the folder read-write "
            f"(not :ro), make it writable for the container user, or put the file there yourself "
            f"(download: {url})"
        )

    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.stem}.", suffix=f".part{path.suffix}", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        log.info("Downloading %s -> %s", url, path)
        with os.fdopen(fd, "wb") as f, requests.get(url, stream=True, timeout=timeout_s) as r:
            r.raise_for_status()
            for chunk in r.iter_content(chunk_size=1 << 20):
                f.write(chunk)
        if layer is not None:
            try:
                layers = [name for name, _ in pyogrio.list_layers(tmp)]
            except Exception as e:  # not a GDAL-readable file at all
                raise RuntimeError(f"Downloaded {url} is not a readable GIS file: {e}") from e
            if layer not in layers:
                raise RuntimeError(f"Downloaded {url} has no layer {layer!r} (layers: {layers})")
        os.replace(tmp, path)  # atomic; if another process won the race, its file is replaced by an equal one
        log.info("Saved %s (%.1f MB)", path, path.stat().st_size / 1e6)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return path


def ensure_resources(
    resources_cfg: Mapping[str, Any] | None,
    resolve_path: Callable[[str], str | os.PathLike[str]] = str,
) -> dict[str, Path]:
    """Ensure every entry of the config's `resources.files` exists; return {name: path}.

    Each entry needs `path`; `url` (download source) and `layer` (checked after
    download) are optional. No `resources` section (None) -> nothing to do.
    Pass hydra.utils.to_absolute_path as resolve_path so relative paths are taken
    from where the program was started, also if hydra changes the working dir.
    """
    if not resources_cfg:
        return {}
    timeout_s = resources_cfg.get("timeout_s", 300)
    return {
        name: ensure_file(
            Path(resolve_path(f["path"])), f.get("url"), layer=f.get("layer"), timeout_s=timeout_s
        )
        for name, f in (resources_cfg.get("files") or {}).items()
    }