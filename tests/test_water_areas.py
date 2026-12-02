"""Tests for the reference water areas (docks of Zeebrugge, Schelde).

The polygons are synthetic, drawn around approximate positions of the Zeebrugge
port and the Zeeschelde near Antwerp. They test the mechanism, not the quality
of a real water mask.
"""

import logging
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import yaml
from cerberus import Validator
from hydra import compose, initialize
from omegaconf import OmegaConf
from pandassta.df import CAT_TYPE, Df, QualityFlags
from shapely.geometry import LineString, box

import df_qc_tools.qc as qc
from df_qc_tools.qc import (
    QCFlagConfig,
    get_bool_depth_above_treshold,
    get_bool_land_region,
    get_bool_natural_earth_land,
    update_flag_history_series,
)
from water_areas import (
    WaterArea,
    exclude_water_areas,
    get_bool_within_water_areas,
    load_water_areas,
)
from yaml_schema import schema

ROOT = Path(__file__).resolve().parents[1]

# (lon, lat), approximate
POSITIONS = {
    "zeebrugge_dock": (3.2063475368848096, 51.34661128136423),  # as in test_qc.py
    "zeebrugge_canal": (3.2075, 51.3150),  # Boudewijnkanaal (approx.)
    "schelde_antwerp": (4.3930, 51.2260),  # Schelde at Antwerp (approx.)
    "brugge": (3.2270907198892886, 51.21143804531792),  # city, land
    "north_sea": (3.1840709669760137, 51.37115902107277),  # off Zeebrugge
}
IN_WATER = {"zeebrugge_dock", "zeebrugge_canal", "schelde_antwerp"}
N_OBS = 3  # observation rows per position (several datastreams share a position)


# --------------------------------------------------------------------------- fixtures
@pytest.fixture
def gpkg_zeebrugge(tmp_path) -> Path:
    """Docks of Zeebrugge, EPSG:4326, layer 'docks' (+ an extra layer first)."""
    path = tmp_path / "resources" / "zeebrugge_docks.gpkg"
    path.parent.mkdir(parents=True, exist_ok=True)
    gpd.GeoDataFrame(
        {"name": ["decoy"]}, geometry=[box(10.0, 60.0, 10.1, 60.1)], crs=4326
    ).to_file(path, layer="other")
    gpd.GeoDataFrame(
        {"name": ["inner port", "Boudewijnkanaal"]},
        geometry=[box(3.195, 51.330, 3.215, 51.355), box(3.200, 51.290, 3.215, 51.330)],
        crs=4326,
    ).to_file(path, layer="docks")
    return path


@pytest.fixture
def gpkg_schelde(tmp_path) -> Path:
    """Zeeschelde Doel-Antwerp, stored in Belgian Lambert 72 (EPSG:31370)."""
    path = tmp_path / "resources" / "schelde.gpkg"
    path.parent.mkdir(parents=True, exist_ok=True)
    line = gpd.GeoSeries([LineString([(4.27, 51.31), (4.3930, 51.2260)])], crs=4326)
    river = line.to_crs(31370).buffer(300)
    gpd.GeoDataFrame({"name": ["Beneden-Zeeschelde"]}, geometry=river).to_file(path)
    return path


@pytest.fixture
def gpkg_far(tmp_path) -> Path:
    """A port far from all positions: must never be read."""
    path = tmp_path / "resources" / "far_port.gpkg"
    path.parent.mkdir(parents=True, exist_ok=True)
    gpd.GeoDataFrame(geometry=[box(5.30, 60.38, 5.33, 60.40)], crs=4326).to_file(path)
    return path


@pytest.fixture
def land_shp(tmp_path) -> Path:
    """Coarse 'land' like Natural Earth: covers docks and Schelde, not the North Sea point."""
    path = tmp_path / "land.shp"
    gpd.GeoDataFrame(geometry=[box(2.5, 51.0, 6.0, 51.36)], crs=4326).to_file(path)
    return path


@pytest.fixture
def df_positions() -> gpd.GeoDataFrame:
    rows = []
    for name, (lon, lat) in POSITIONS.items():
        for _ in range(N_OBS):
            rows.append({"name": name, Df.LONG: lon, Df.LAT: lat})
    df = pd.DataFrame(rows)
    df.index = pd.RangeIndex(100, 100 + len(df))  # index not starting at 0
    df[Df.QC_FLAG] = pd.Series(QualityFlags.NO_QUALITY_CONTROL, index=df.index).astype(CAT_TYPE)
    df[Df.FEATURE_QC_FLAG] = df[Df.QC_FLAG].copy()
    df[Df.REGION] = None
    return gpd.GeoDataFrame(
        df, geometry=gpd.points_from_xy(df[Df.LONG], df[Df.LAT]), crs="EPSG:4326"
    )


@pytest.fixture
def areas(gpkg_zeebrugge, gpkg_schelde) -> list[WaterArea]:
    return load_water_areas(
        [
            {"path": str(gpkg_zeebrugge), "layer": "docks", "name": "Zeebrugge docks"},
            str(gpkg_schelde),
        ]
    )


def names_true(df, bool_series) -> set:
    return set(df.loc[bool_series[bool_series].index, "name"])


# --------------------------------------------------------------------------- config
class TestWaterAreasConfig:
    def test_hydra_compose(self):
        with initialize(config_path="./conf", version_base="1.2"):
            cfg = compose("conf_water_areas.yaml")
        entries = cfg.location.get("water_areas")
        assert len(entries) == 2
        assert entries[0].path == "resources/zeebrugge_docks.gpkg"
        assert entries[0].layer == "docks"
        assert entries[1] == "resources/schelde.gpkg"

    def test_hydra_entries_load_relative_to_cwd(
        self, tmp_path, monkeypatch, gpkg_zeebrugge, gpkg_schelde
    ):
        with initialize(config_path="./conf", version_base="1.2"):
            cfg = compose("conf_water_areas.yaml")
        monkeypatch.chdir(tmp_path)
        areas = load_water_areas(cfg.location.get("water_areas"))
        assert [a.name for a in areas] == ["Zeebrugge docks", "schelde.gpkg"]
        assert areas[0].path == gpkg_zeebrugge
        assert areas[1].crs.to_epsg() == 31370

    def test_old_config_has_no_water_areas(self):
        with initialize(config_path="./conf", version_base="1.2"):
            cfg = compose("conf_base.yaml")
        assert getattr(cfg, "location", {}).get("water_areas", None) is None
        assert load_water_areas(getattr(cfg, "location", {}).get("water_areas", None)) == []

    @pytest.mark.parametrize("file", ["conf/config.yaml", "conf/config_testing.yaml"])
    def test_schema_existing_configs_still_valid(self, file):
        v = Validator(schema)  # type: ignore
        with open(ROOT / file) as f:
            assert v.validate(yaml.safe_load(f)), v.errors  # type: ignore

    @pytest.mark.parametrize(
        "water_areas",
        [
            None,
            [],
            ["resources/a.gpkg"],
            [{"path": "resources/a.gpkg"}],
            [{"path": "a.gpkg", "layer": "l", "name": "n"}, "b.gpkg"],
        ],
    )
    def test_schema_valid_water_areas(self, water_areas):
        with open(ROOT / "conf/config.yaml") as f:
            conf = yaml.safe_load(f)
        conf["location"]["water_areas"] = water_areas
        v = Validator(schema)  # type: ignore
        assert v.validate(conf), v.errors  # type: ignore

    @pytest.mark.parametrize(
        "water_areas",
        [
            "resources/a.gpkg",  # not a list
            [{"layer": "l"}],  # path missing
            [{"path": ""}],
            [{"path": "a.gpkg", "unknown": 1}],
            [3],
        ],
    )
    def test_schema_invalid_water_areas(self, water_areas):
        with open(ROOT / "conf/config.yaml") as f:
            conf = yaml.safe_load(f)
        conf["location"]["water_areas"] = water_areas
        assert not Validator(schema).validate(conf)  # type: ignore

    def test_load_none_and_empty(self):
        assert load_water_areas(None) == []
        assert load_water_areas([]) == []
        assert load_water_areas(OmegaConf.create([])) == []

    def test_missing_file_is_skipped_with_warning(self, tmp_path, caplog, gpkg_zeebrugge):
        with caplog.at_level(logging.WARNING, logger="water_areas"):
            areas = load_water_areas([str(tmp_path / "nope.gpkg"), str(gpkg_zeebrugge)])
        assert len(areas) == 1
        assert "nope.gpkg" in caplog.text and "skipped" in caplog.text

    def test_missing_layer_is_skipped(self, gpkg_zeebrugge, caplog):
        with caplog.at_level(logging.WARNING, logger="water_areas"):
            assert load_water_areas([{"path": str(gpkg_zeebrugge), "layer": "nope"}]) == []

    def test_default_layer_is_first(self, gpkg_zeebrugge):
        (area,) = load_water_areas([str(gpkg_zeebrugge)])
        assert area.bounds == pytest.approx((10.0, 60.0, 10.1, 60.1))

    def test_bounds_read_without_features(self, gpkg_zeebrugge, gpkg_schelde, areas):
        assert areas[0].bounds == pytest.approx(
            tuple(gpd.read_file(gpkg_zeebrugge, layer="docks").total_bounds)
        )
        assert areas[1].bounds == pytest.approx(tuple(gpd.read_file(gpkg_schelde).total_bounds))
        assert all(a.n_reads == 0 for a in areas)  # only metadata so far

    def test_bounds_in_other_crs(self, areas):
        minx, miny, maxx, maxy = areas[1].bounds_in("EPSG:4326")
        lon, lat = POSITIONS["schelde_antwerp"]
        assert minx < lon < maxx and miny < lat < maxy


# --------------------------------------------------------------------------- bbox selection
class TestBboxSelection:
    def test_far_area_never_read(self, df_positions, gpkg_far, caplog):
        (far,) = load_water_areas([str(gpkg_far)])
        with caplog.at_level(logging.DEBUG, logger="water_areas"):
            out = get_bool_within_water_areas(df_positions, [far])
        assert not out.any()
        assert far.n_reads == 0
        assert "no overlap" in caplog.text

    def test_only_overlapping_area_read(self, df_positions, areas):
        mask = df_positions["name"] == "zeebrugge_dock"
        get_bool_within_water_areas(df_positions, areas, mask=mask)
        zeebrugge, schelde = areas
        assert zeebrugge.n_reads == 1
        assert schelde.n_reads == 0  # Schelde extent does not reach Zeebrugge

    def test_cache_reused_for_contained_bbox(self, df_positions, areas):
        zeebrugge = areas[0]
        both = df_positions["name"].isin(["zeebrugge_dock", "zeebrugge_canal"])
        get_bool_within_water_areas(df_positions, [zeebrugge], mask=both)
        get_bool_within_water_areas(
            df_positions, [zeebrugge], mask=df_positions["name"] == "zeebrugge_canal"
        )
        assert zeebrugge.n_reads == 1

    def test_cache_grows_for_new_bbox(self, df_positions, areas):
        zeebrugge = areas[0]
        get_bool_within_water_areas(
            df_positions, [zeebrugge], mask=df_positions["name"] == "zeebrugge_dock"
        )
        out = get_bool_within_water_areas(
            df_positions, [zeebrugge], mask=df_positions["name"] == "zeebrugge_canal"
        )
        assert zeebrugge.n_reads == 2
        assert names_true(df_positions, out) == {"zeebrugge_canal"}

    def test_read_limited_to_bbox(self, df_positions, gpkg_zeebrugge):
        (area,) = load_water_areas([{"path": str(gpkg_zeebrugge), "layer": "docks"}])
        mask = df_positions["name"] == "zeebrugge_dock"
        get_bool_within_water_areas(df_positions, [area], mask=mask)
        assert len(area._loaded) == 1  # only the inner port polygon, not the canal

    def test_nothing_read_when_mask_empty(self, df_positions, areas):
        out = get_bool_within_water_areas(
            df_positions, areas, mask=pd.Series(False, index=df_positions.index)
        )
        assert not out.any()
        assert all(a.n_reads == 0 for a in areas)


# --------------------------------------------------------------------------- within
class TestWithin:
    def test_docks_and_schelde_inside(self, df_positions, areas):
        out = get_bool_within_water_areas(df_positions, areas)
        assert out.index.equals(df_positions.index)
        assert names_true(df_positions, out) == IN_WATER
        assert int(out.sum()) == len(IN_WATER) * N_OBS

    def test_each_area_on_its_own(self, df_positions, areas):
        zeebrugge, schelde = areas
        assert names_true(df_positions, get_bool_within_water_areas(df_positions, [zeebrugge])) == {
            "zeebrugge_dock",
            "zeebrugge_canal",
        }
        assert names_true(df_positions, get_bool_within_water_areas(df_positions, [schelde])) == {
            "schelde_antwerp"
        }

    def test_mask_respected(self, df_positions, areas):
        mask = df_positions["name"].isin(["schelde_antwerp", "brugge"])
        out = get_bool_within_water_areas(df_positions, areas, mask=mask)
        assert names_true(df_positions, out) == {"schelde_antwerp"}

    def test_mask_on_subset_index(self, df_positions, areas):
        mask = pd.Series(True, index=df_positions.index[df_positions["name"] == "zeebrugge_dock"])
        out = get_bool_within_water_areas(df_positions, areas, mask=mask)
        assert names_true(df_positions, out) == {"zeebrugge_dock"}

    def test_unique_positions_logged(self, df_positions, areas, caplog):
        with caplog.at_level(logging.INFO, logger="water_areas"):
            get_bool_within_water_areas(df_positions, areas)
        # 5 unique positions, not 15 rows
        assert "2 of 5 checked positions inside" in caplog.text  # Zeebrugge
        assert "1 of 3 checked positions inside" in caplog.text  # Schelde: only remaining ones

    def test_nan_positions_ignored(self, df_positions, areas):
        df = df_positions.copy()
        df.loc[df.index[0], "geometry"] = None
        df.loc[df.index[1], Df.LONG] = np.nan
        df.loc[df.index[1], "geometry"] = gpd.points_from_xy([np.nan], [np.nan])[0]
        out = get_bool_within_water_areas(df, areas)
        assert not out.iloc[:2].any()
        assert out.index.equals(df.index)

    def test_points_in_other_crs(self, df_positions, areas):
        df_lambert = df_positions.to_crs(31370)
        out = get_bool_within_water_areas(df_lambert, areas)
        assert names_true(df_lambert, out) == IN_WATER


# --------------------------------------------------------------------------- wrapper
class TestExcludeWrapper:
    def test_identity_without_areas(self):
        assert exclude_water_areas(get_bool_land_region, [], "x") is get_bool_land_region

    def test_bool_reduced_and_logged(self, df_positions, areas, land_shp, caplog):
        base = lambda df: get_bool_natural_earth_land(df, path_shp=land_shp)  # noqa: E731
        wrapped = exclude_water_areas(base, areas, "Intersect_ne_land_polynomial")
        with caplog.at_level(logging.INFO, logger="water_areas"):
            out = wrapped(df_positions)
        assert names_true(df_positions, base(df_positions)) == IN_WATER | {"brugge"}
        assert names_true(df_positions, out) == {"brugge"}
        assert "Intersect_ne_land_polynomial: 9 of 12 flagged rows (3 positions)" in caplog.text

    def test_no_read_when_check_flags_nothing(self, df_positions, areas):
        wrapped = exclude_water_areas(
            lambda df: pd.Series(False, index=df.index), areas, "none"
        )
        assert not wrapped(df_positions).any()
        assert all(a.n_reads == 0 for a in areas)


# --------------------------------------------------------------------------- flagging
class TestFlagging:
    def _ne_config(self, land_shp, areas):
        return QCFlagConfig(
            "Intersect_ne_land_polynomial",
            bool_function=exclude_water_areas(
                lambda df: get_bool_natural_earth_land(df, path_shp=land_shp),
                areas,
                "Intersect_ne_land_polynomial",
            ),
            bool_merge_function=lambda x, y: y,
            flag_on_true=QualityFlags.BAD,
            flag_on_false=QualityFlags.NO_QUALITY_CONTROL,
            flag_on_nan=QualityFlags.NO_QUALITY_CONTROL,
        )

    def test_old_behaviour_without_areas(self, df_positions, land_shp):
        flags = self._ne_config(land_shp, []).execute(df_positions, column=Df.FEATURE_QC_FLAG)
        bad = flags == QualityFlags.BAD
        assert names_true(df_positions, bad) == IN_WATER | {"brugge"}

    def test_ne_land_not_bad_in_docks_and_schelde(self, df_positions, land_shp, areas):
        flags = self._ne_config(land_shp, areas).execute(df_positions, column=Df.FEATURE_QC_FLAG)
        bad = flags == QualityFlags.BAD
        assert names_true(df_positions, bad) == {"brugge"}
        assert (flags[df_positions["name"].isin(IN_WATER)] == QualityFlags.NO_QUALITY_CONTROL).all()

    def test_history_only_for_flagged(self, df_positions, land_shp, areas):
        cfg = self._ne_config(land_shp, areas)
        cfg.execute(df_positions, column=Df.FEATURE_QC_FLAG)
        history = update_flag_history_series(pd.Series(dtype=object), cfg)
        assert set(df_positions.loc[history.index, "name"]) == {"brugge"}

    def test_depth_ne_land_inherits_exception(self, df_positions, land_shp, areas, monkeypatch):
        # ETOPO says "above sea level" everywhere -> every checked row would be BAD
        monkeypatch.setattr(qc, "get_depth_from_etop", lambda lat, lon, etop_file=None: np.full(len(lat), 5.0))
        ne = self._ne_config(land_shp, areas)
        df = df_positions.copy()
        df[Df.FEATURE_QC_FLAG] = ne.execute(df, column=Df.FEATURE_QC_FLAG)
        depth = QCFlagConfig(
            "Depth_ne_land",
            bool_function=lambda d: get_bool_depth_above_treshold(
                d, threshold=0.0, mask_to_check=ne.bool_series
            ),
            bool_merge_function=max,
            flag_on_true=QualityFlags.BAD,
            flag_on_false=QualityFlags.NO_QUALITY_CONTROL,
            flag_on_nan=QualityFlags.NO_QUALITY_CONTROL,
        )
        df[Df.QC_FLAG] = depth.execute(df, column=Df.FEATURE_QC_FLAG)
        assert names_true(df, df[Df.QC_FLAG] == QualityFlags.BAD) == {"brugge"}

    def test_region_depth_check(self, df_positions, areas, monkeypatch):
        # Seavox path: rows without region are depth-checked; ETOPO says land everywhere
        monkeypatch.setattr(qc, "get_depth_from_etop", lambda lat, lon, etop_file=None: np.full(len(lat), 5.0))
        cfg = QCFlagConfig(
            "Depth",
            bool_function=exclude_water_areas(
                lambda d: get_bool_depth_above_treshold(d, threshold=0.0), areas, "Depth"
            ),
            bool_merge_function=max,
            flag_on_true=QualityFlags.BAD,
            flag_on_false=QualityFlags.NO_QUALITY_CONTROL,
        )
        flags = cfg.execute(df_positions)
        assert names_true(df_positions, flags == QualityFlags.BAD) == {"brugge", "north_sea"}

    def test_region_mainland_check(self, df_positions, areas):
        df = df_positions.copy()
        df[Df.REGION] = np.where(df["name"] == "north_sea", "North Sea", "Belgium mainland")
        cfg = QCFlagConfig(
            "Region mainland",
            bool_function=exclude_water_areas(get_bool_land_region, areas, "Region mainland"),
            bool_merge_function=max,
            flag_on_true=QualityFlags.BAD,
            flag_on_false=QualityFlags.NO_QUALITY_CONTROL,
        )
        flags = cfg.execute(df)
        assert names_true(df, flags == QualityFlags.BAD) == {"brugge"}

    def test_existing_worse_flag_kept_with_max_merge(self, df_positions, areas, land_shp):
        # With max merge a BAD already present (e.g. from the database) is not lowered.
        df = df_positions.copy()
        df[Df.QC_FLAG] = pd.Series(QualityFlags.BAD, index=df.index).astype(CAT_TYPE)
        cfg = QCFlagConfig(
            "x",
            bool_function=exclude_water_areas(
                lambda d: get_bool_natural_earth_land(d, path_shp=land_shp), areas, "x"
            ),
            bool_merge_function=max,
            flag_on_true=QualityFlags.BAD,
            flag_on_false=QualityFlags.NO_QUALITY_CONTROL,
        )
        assert (cfg.execute(df) == QualityFlags.BAD).all()
