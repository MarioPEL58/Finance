import streamlit as st

from utils.i18n import t

from components.render_table import (
    render_monthly_heatmap,
    render_monthly_statistics,
)


# --------------------------------------------------
# Analisi rendimenti mensili
# --------------------------------------------------

def render_monthly_analysis(
    monthly_df,
    cumulative_df,
    summary,
    monthly_stats,
):

    with st.expander(
        t("monthly_analysis_title"),
        expanded=False,
        key="exp_monthly",
        on_change="rerun",
    ):

        # -----------------------------------
        # Heatmap rendimenti mensili
        # -----------------------------------

        render_monthly_heatmap(
            monthly_df,
            cumulative_df,
            summary,
        )

        # -----------------------------------
        # Statistiche mensili
        # -----------------------------------

        render_monthly_statistics(
            monthly_stats
        )