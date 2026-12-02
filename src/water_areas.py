"""Reference water areas (GeoPackages) used as exceptions for the land checks.

Coarse land checks (Natural Earth land polygons, ETOPO depth, SeaVox "mainland")
flag positions inside harbour docks and estuaries (e.g. Zeebrugge, Zeeschelde)
as land. Positions that fall inside one of the configured water areas are taken
out of the boolean of those checks, before it is turned into a flag.

Cost is kept low by:
- only testing positions the land check flagged (usually few),
- testing unique positions instead of every observation row,
- skipping a GeoPackage whose extent does not overlap those positions,
- reading only the features inside the positions' bounding box (GeoPackage
  R-tree index) and caching what was read for the rest of the run.

Configuration (optional, under ``location``)::

    location:
      water_areas:
        - path: resources/water_exceptions.gpkg   # relative to the working dir
          layer: wtz_navigable_4326                # optional, default first layer
          name: GRB navigable water                # optional, used in the logs
        - resources/another_port.gpkg              # short form: path only

Without ``water_areas`` nothing changes.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
import shapely
from pyproj import CRS
from pyproj.transformer import Transformer

log = logging.getLogger(__name__)

Bounds = tuple[float, float, float, float]


def _bounds_overlap(a: Bounds, b: Bounds) -> bool:
    return not (a[2] < b[0] or b[2] < a[0] or a[3] < b[1] or b[3] < a[1])


def _bounds_contain(outer: Bounds, inner: Bounds) -> bool:
    return (
        outer[0] <= inner[0]
        and outer[1] <= inner[1]
        and outer[2] >= inner[2]
        and outer[3] >= inner[3]
    )


def _transform_bounds(bounds: Bounds, src, dst) -> Bounds:
    src, dst = CRS.from_user_input(src), CRS.from_user_input(dst)
    if src == dst:
        return tuple(float(v) for v in bounds)  # type: ignore[return-value]
    t = Transformer.from_crs(src, dst, always_xy=True)
    return tuple(float(v) for v in t.transform_bounds(*bounds, densify_pts=21))  # type: ignore[return-value]


@dataclass
class WaterArea:
    """One GeoPackage layer with water polygons. Extent is read once, features lazily."""

    path: Path
    layer: str | None = None
    name: str = ""
    crs: CRS | None = None
    bounds: Bounds | None = None  # in the layer CRS
    _bounds_cache: dict = field(default_factory=dict, repr=False)
    _loaded: gpd.GeoSeries | None = field(default=None, repr=False)
    _loaded_bounds: Bounds | None = field(default=None, repr=False)
    n_reads: int = 0  # number of feature reads, for logging/tests

    @classmethod
    def from_config(cls, entry) -> "WaterArea":
        if isinstance(entry, (str, Path)):
            entry = {"path": str(entry)}
        path = Path(entry["path"])
        if not path.is_absolute():
            path = Path().absolute().joinpath(path)
        layer = entry.get("layer", None)
        name = entry.get("name", None) or (
            f"{path.name}:{layer}" if layer else path.name
        )
        area = cls(path=path, layer=layer, name=name)
        # Extent from the GeoPackage metadata/R-tree: cheap, no features are read.
        info = pyogrio.read_info(path, layer=layer, force_total_bounds=True)
        area.crs = CRS.from_user_input(info["crs"]) if info["crs"] else None
        if area.crs is None:
            raise ValueError(f"Water area {name}: layer has no CRS")
        area.bounds = tuple(float(v) for v in info["total_bounds"])  # type: ignore[assignment]
        return area

    def bounds_in(self, crs) -> Bounds:
        key = CRS.from_user_input(crs).to_wkt()
        if key not in self._bounds_cache:
            self._bounds_cache[key] = _transform_bounds(self.bounds, self.crs, crs)  # type: ignore[arg-type]
        return self._bounds_cache[key]

    def geometries(self, bounds: Bounds, crs) -> gpd.GeoSeries:
        """Polygons intersecting `bounds` (given in `crs`), returned in `crs`.

        A previous read that covers `bounds` is reused; otherwise the union of
        the old and new bounds is read, so the cache only grows.
        """
        crs = CRS.from_user_input(crs)
        if self._loaded is not None and _bounds_contain(self._loaded_bounds, bounds):  # type: ignore[arg-type]
            return self._loaded
        if self._loaded_bounds is not None:
            b = self._loaded_bounds
            bounds = (
                min(b[0], bounds[0]),
                min(b[1], bounds[1]),
                max(b[2], bounds[2]),
                max(b[3], bounds[3]),
            )
        bbox_layer = _transform_bounds(bounds, crs, self.crs)
        gdf = gpd.read_file(
            self.path, layer=self.layer, bbox=bbox_layer, columns=[], engine="pyogrio"
        )
        self.n_reads += 1
        geoms = gdf.geometry
        if geoms.crs is None:
            geoms = geoms.set_crs(self.crs)
        if CRS.from_user_input(geoms.crs) != crs:
            geoms = geoms.to_crs(crs)
        self._loaded = geoms[~geoms.is_empty & geoms.notna()].reset_index(drop=True)
        self._loaded_bounds = bounds
        log.debug(f"Water area {self.name}: read {len(self._loaded)} polygons for {bounds}")
        return self._loaded


def load_water_areas(entries: Iterable | None) -> list[WaterArea]:
    """Build the water areas from config. Unreadable entries are logged and skipped."""
    if not entries:
        return []
    areas = []
    for entry in entries:
        try:
            area = WaterArea.from_config(entry)
        except Exception as e:  # never stop the QC run for a missing reference file
            log.warning(f"Water area {entry} skipped: {e}")
            continue
        log.info(f"Water area {area.name} loaded: extent {area.bounds} ({area.crs.to_string()})")  # type: ignore[union-attr]
        areas.append(area)
    return areas


def get_bool_within_water_areas(
    df: gpd.GeoDataFrame, water_areas: list[WaterArea], mask: pd.Series | None = None
) -> pd.Series:
    """True for rows (restricted to `mask`) whose position lies within any water area."""
    out = pd.Series(False, index=df.index)
    if not water_areas or df.empty:
        return out
    if mask is not None:
        mask = mask.reindex(df.index, fill_value=False).astype(bool)
        df = df.loc[mask]
    if df.empty or df.crs is None:
        return out

    # Unique positions: every observation row repeats the position of its feature.
    xy = shapely.get_coordinates(df.geometry.values)
    if len(xy) != len(df):  # empty/None geometries present
        arr = df.geometry.values
        df = df.loc[~shapely.is_missing(arr) & ~shapely.is_empty(arr)]
        xy = shapely.get_coordinates(df.geometry.values)
    finite = np.isfinite(xy).all(axis=1)
    df, xy = df.loc[finite], xy[finite]
    if df.empty:
        return out
    uniq, inverse = np.unique(xy, axis=0, return_inverse=True)
    inverse = inverse.reshape(-1)
    points = gpd.GeoSeries(gpd.points_from_xy(uniq[:, 0], uniq[:, 1]), crs=df.crs)
    pts_bounds: Bounds = tuple(float(v) for v in points.total_bounds)  # type: ignore[assignment]

    inside_uniq = np.zeros(len(uniq), dtype=bool)
    for area in water_areas:
        if not _bounds_overlap(area.bounds_in(df.crs), pts_bounds):
            log.debug(f"Water area {area.name}: no overlap with positions, skipped")
            continue
        todo = ~inside_uniq
        polys = area.geometries(pts_bounds, df.crs)
        if polys.empty:
            continue
        idx_pts, _ = polys.sindex.query(points.values[todo], predicate="within")
        hit = np.flatnonzero(todo)[np.unique(idx_pts)]
        inside_uniq[hit] = True
        log.info(
            f"Water area {area.name}: {len(hit)} of {int(todo.sum())} checked positions inside"
        )
        if inside_uniq.all():
            break

    out.loc[df.index] = inside_uniq[inverse]
    return out


def exclude_water_areas(
    bool_function: Callable[[gpd.GeoDataFrame], pd.Series],
    water_areas: list[WaterArea],
    label: str = "",
) -> Callable[[gpd.GeoDataFrame], pd.Series]:
    """Wrap a land check: rows inside a water area become False.

    Returns `bool_function` unchanged when no water areas are configured.
    """
    if not water_areas:
        return bool_function

    def wrapped(df: gpd.GeoDataFrame) -> pd.Series:
        bool_in = bool_function(df)
        if not bool(bool_in.any()):
            return bool_in
        inside = get_bool_within_water_areas(
            df.loc[bool_in.index], water_areas, mask=bool_in
        ).reindex(bool_in.index, fill_value=False)
        n_rows = int(inside.sum())
        if n_rows:
            n_pos = int(df.geometry.loc[inside[inside].index].drop_duplicates().shape[0])
            log.info(
                f"{label}: {n_rows} of {int(bool_in.sum())} flagged rows ({n_pos} positions) "
                "inside reference water areas; not flagged"
            )
        return bool_in & ~inside

    return wrapped
