import streamlit as st

from services.seasonality import color_monthly_table
from components.monthly_summary import render_monthly_summary


def render_historical_table(results_df):

    st.markdown("### Storico")

    table_df = (
        results_df[["Anno", "Performance"]]
        .sort_values("Anno")
        .set_index("Anno")
        .T
    )

    st.dataframe(
        table_df,
        width="stretch",
    )


def render_monthly_heatmap(
    monthly_df,
    cumulative_df,
    summary,
):

    table_view = st.radio(
        "Vista heatmap",
        ["Mensile", "Cumulata"],
        horizontal=True,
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
        column_config={
            "Anno": st.column_config.TextColumn(
                "Anno",
                width="small",
            )
        },
    )

    if table_view == "Mensile":
        render_monthly_summary(summary)