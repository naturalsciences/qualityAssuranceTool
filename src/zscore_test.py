import copy
import logging
import os
import queue
import sys
import threading
import time
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin

import aenum
import geopandas as gpd
import hydra
import pandas as pd
from df_qc_tools.config import QCconf, filter_cfg_to_query
from df_qc_tools.qc import (
    FEATURES_BODY_TEMPLATE,
    QCFlagConfig,
    calc_gradient_results,
    calc_zscore_results,
    get_bool_depth_above_treshold,
    get_bool_exceed_max_acceleration,
    get_bool_exceed_max_velocity,
    get_bool_land_region,
    get_bool_natural_earth_land,
    get_bool_null_region,
    get_bool_out_of_range,
    get_bool_spacial_outlier_compared_to_median,
    get_qc_flag_from_bool,
    qc_dependent_quantity_base,
    qc_dependent_quantity_secondary,
    update_flag_history_series,
)
from dotenv import load_dotenv
from omegaconf import OmegaConf, dictconfig
from pandassta.df import (
    CAT_TYPE,
    Df,
    QualityFlags,
    df_type_conversions,
    get_dt_velocity_and_acceleration_series,
)
from pandassta.sta import Entities, Properties, Settings
from pandassta.sta_requests import (
    Entity,
    Query,
    config,
    create_patch_json,
    get_all_data,
    get_elev_netcdf,
    get_ne_10m_shp,
    patch_qc_flags,
    set_dryrun_var,
    set_sta_url,
    write_patch_to_file,
)
from searegion_detection.pandaseavox import intersect_df_region

import pandas as pd
import numpy as np
import plotly.graph_objects as go
from ipywidgets import interact, FloatSlider
from datetime import datetime, timedelta

# --- Sample Data (replace with your real df) ---
np.random.seed(1)
n = 100
df = pd.DataFrame({
    "TIME": [datetime.now() + timedelta(minutes=i) for i in range(n)],
    "RESULT": np.random.normal(loc=0, scale=1, size=n),
})
df["ZSCORE"] = (df["RESULT"] - df["RESULT"].mean()) / df["RESULT"].std()

# --- Plotting function ---
def plot_plotly_zscore(df, Zlim: float = 3.0):
    mask_outlier = df["ZSCORE"].abs() > Zlim
    mask_normal = ~mask_outlier

    fig = go.Figure()

    # RESULT Plot
    fig.add_trace(go.Scatter(
        x=df["TIME"][mask_normal],
        y=df["RESULT"][mask_normal],
        mode='markers',
        name='Result (normal)',
        marker=dict(color='blue')
    ))
    fig.add_trace(go.Scatter(
        x=df["TIME"][mask_outlier],
        y=df["RESULT"][mask_outlier],
        mode='markers',
        name='Result (|z| > Zlim)',
        marker=dict(color='orange')
    ))

    # ZSCORE Plot
    fig.add_trace(go.Scatter(
        x=df["TIME"][mask_normal],
        y=df["ZSCORE"][mask_normal],
        mode='markers',
        name='ZScore (normal)',
        marker=dict(color='blue'),
        yaxis="y2"
    ))
    fig.add_trace(go.Scatter(
        x=df["TIME"][mask_outlier],
        y=df["ZSCORE"][mask_outlier],
        mode='markers',
        name='ZScore (|z| > Zlim)',
        marker=dict(color='orange'),
        yaxis="y2"
    ))

    # Layout with two Y axes
    fig.update_layout(
        title=f"Result and Z-Score Colored by |Z| > {Zlim}",
        xaxis=dict(title="Time"),
        yaxis=dict(title="Result"),
        yaxis2=dict(title="ZScore", overlaying="y", side="right"),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )

    fig.show()

# --- Interactive Widget ---

def main():
    df = pd.read_parquet(
        Path(__file__).parent.parent / "resources" / "test_zscore.parquet"
    )
    df[Df.QC_FLAG] = df[Df.QC_FLAG].apply(lambda x: QualityFlags(int(x))).astype(CAT_TYPE)

    interact(lambda Zlim: plot_plotly_zscore(df, Zlim), Zlim=FloatSlider(value=2, min=0, max=5, step=0.1, description="Threshold Z"))
    pass


if __name__ == "__main__":
    main()