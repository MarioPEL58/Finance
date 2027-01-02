import streamlit as st

from utils.i18n import t

from components.highs_chart import render_highs_chart
from components.highs_scatter import render_highs_scatter


# --------------------------------------------------
# Contenuto analisi nuovi massimi annuali
# --------------------------------------------------

def render_annual_highs_content(
    highs_df,
    close,
):

    # -----------------------------------
    # Grafico nuovi massimi per mese
    # -----------------------------------

    render_highs_chart(
        highs_df
    )

    # -----------------------------------
    # Scatter nuovi massimi annuali
    # -----------------------------------

    render_highs_scatter(
        close
    )


# --------------------------------------------------
# Expander analisi nuovi massimi annuali
# --------------------------------------------------

def render_annual_highs_analysis(
    highs_df,
    close,
):

    with st.expander(
        t("annual_highs_analysis_title"),
        expanded=False,
        key="exp_highs",
        on_change="rerun",
    ):

        render_annual_highs_content(
            highs_df=highs_df,
            close=close,
        )