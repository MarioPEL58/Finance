import streamlit as st
from utils.i18n import t

from services.seasonality import color_monthly_table
from components.monthly_summary import render_monthly_summary

def save_heatmap_selection():
    st.session_state["heatmap_selection"] = (
        st.session_state["heatmap_view"]
    )

def render_historical_table(results_df):

    st.markdown(f"### {t('table_history')}")

    table_df = (
        results_df[["Anno", "Performance"]]
        .sort_values("Anno")
        .set_index("Anno")
        .T
    )

    # Traduzione dell'etichetta della riga
    table_df.index = [
        t("table_return")
    ]

    st.dataframe(
        table_df,
        width="stretch",
    )


def render_monthly_heatmap(
    monthly_df,
    cumulative_df,
    summary,
):

    # Stato persistente indipendente dal widget
    if "heatmap_selection" not in st.session_state:
        st.session_state["heatmap_selection"] = "Mensile"

    # Ripristina la scelta prima di creare il widget
    st.session_state["heatmap_view"] = (
        st.session_state["heatmap_selection"]
    )

    table_view = st.radio(
        t("table_heatmap_view"),
        ["Mensile", "Cumulata"],
        horizontal=True,
        format_func=lambda x: (
            t("table_monthly")
            if x == "Mensile"
            else t("table_cumulative")
        ),
        key="heatmap_view",
        on_change=save_heatmap_selection,
    )

    selected_df = (
        monthly_df
        if table_view == "Mensile"
        else cumulative_df
    )

    data_columns = [
        col
        for col in selected_df.columns
        if col != "Anno"
    ]

    format_dict = {
        col: "{:.2f}%"
        for col in data_columns
    }

    format_dict["Anno"] = "{:.0f}"

    # -----------------------------------
    # Traduzione intestazioni mesi
    # -----------------------------------

    month_keys = [
        "jan", "feb", "mar", "apr",
        "may", "jun", "jul", "aug",
        "sep", "oct", "nov", "dec",
    ]

    month_columns = [
        col for col in selected_df.columns
        if col not in ("Anno", "Totale")
    ]

    column_config = {
        "Anno": st.column_config.TextColumn(
            t("table_year"),
            width="small",
        )
    }

    for col, key in zip(month_columns, month_keys):
        column_config[col] = st.column_config.NumberColumn(
            t(key),
            format="%.2f%%",
        )
    # Traduzione colonna Totale
    if "Totale" in selected_df.columns:
        column_config["Totale"] = st.column_config.NumberColumn(
            t("table_total"),
            format="%.2f%%",
        )

    styled_df = (
        selected_df.style
        .format(format_dict)
        .map(
            color_monthly_table,
            subset=data_columns,
        )
    )

    st.dataframe(
        styled_df,
        width="stretch",
        hide_index=True,
         column_config=column_config,
    )

    if table_view == "Mensile":
        render_monthly_summary(summary)