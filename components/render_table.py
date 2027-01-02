import streamlit as st
import plotly.express as px
from utils.i18n import t
from config import UI_CHART_STYLE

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
    # Anni in ordine decrescente: più recenti in alto
    selected_df = selected_df.sort_values(
        by="Anno",
        ascending=False,
    ).copy()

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

def render_monthly_statistics(monthly_stats):

    if monthly_stats is None or monthly_stats.empty:
        return

    with st.expander(
        t("monthly_stats_title"),
        expanded=False,
    ):

        table_df = monthly_stats.copy()

        month_map = {
            "Gen": t("jan"),
            "Feb": t("feb"),
            "Mar": t("mar"),
            "Apr": t("apr"),
            "Mag": t("may"),
            "Giu": t("jun"),
            "Lug": t("jul"),
            "Ago": t("aug"),
            "Set": t("sep"),
            "Ott": t("oct"),
            "Nov": t("nov"),
            "Dic": t("dec"),
        }

        table_df["Mese"] = table_df["Mese"].replace(
            month_map
        )
        # -----------------------------------
        # KPI stagionalità mensile
        # -----------------------------------

        best_month = table_df.loc[
            table_df["Media"].idxmax()
        ]

        worst_month = table_df.loc[
            table_df["Media"].idxmin()
        ]

        most_positive_month = table_df.loc[
            table_df["Positivi"].idxmax()
        ]

        least_positive_month = table_df.loc[
            table_df["Positivi"].idxmin()
        ]
        c1, c2, c3, c4  = st.columns(4)

        with c1:
            st.metric(
                t("monthly_best_month"),
                best_month["Mese"],
                f"{best_month['Media']:+.2f}%",
            )

        with c2:
            st.metric(
                t("monthly_worst_month"),
                worst_month["Mese"],
                f"{worst_month['Media']:+.2f}%",
            )

        with c3:
            st.metric(
                t("monthly_positive_month"),
                most_positive_month["Mese"],
                f"{most_positive_month['Positivi']:.1f}%",
            )

        with c4:
            st.metric(
                t("monthly_least_positive_month"),
                least_positive_month["Mese"],
                f"{least_positive_month['Positivi']:.1f}%",
                delta_color="inverse",
            )

        styled_df = table_df.style.format({
            "Media": "{:+.2f}%",
            "Mediana": "{:+.2f}%",
            "Positivi": "{:.1f}%",
            "Osservazioni": "{:.0f}",
        })

        st.dataframe(
            styled_df,
            hide_index=True,
            width="stretch",
            column_config={
                "Mese": t("monthly_stats_month"),
                "Media": t("monthly_stats_average"),
                "Mediana": t("monthly_stats_median"),
                "Positivi": t("monthly_stats_positive"),
                "Osservazioni": t("monthly_stats_observations"),
            },
        )
        # -----------------------------------
        # Grafico rendimenti medi mensili
        # -----------------------------------

        chart_df = table_df.copy()

        # Colori in base al rendimento
        chart_df["Colore"] = chart_df["Media"].apply(
            lambda x: "positive" if x >= 0 else "negative"
        )

        fig = px.bar(
            chart_df,
            x="Mese",
            y="Media",
            color="Colore",
            color_discrete_map={
                "positive": UI_CHART_STYLE["color_positive"],
                "negative": UI_CHART_STYLE["color_negative"],
            },
            text="Media",
            labels={
                "Mese": t("monthly_stats_month"),
                "Media": t("monthly_stats_average"),
            },
            category_orders={
                "Mese": [
                    t("jan"),
                    t("feb"),
                    t("mar"),
                    t("apr"),
                    t("may"),
                    t("jun"),
                    t("jul"),
                    t("aug"),
                    t("sep"),
                    t("oct"),
                    t("nov"),
                    t("dec"),
                ]
            },
            title=t("monthly_stats_chart_title"),
        )

        fig.update_traces(
            texttemplate="%{y:.2f}%",
            textposition="outside",
            cliponaxis=False,
        )

        fig.add_hline(
            y=0,
            line_color="gray",
            line_width=1,
        )

        fig.update_layout(
            height=450,
            showlegend=False,
            bargap=0.25,
            yaxis_title=t("monthly_stats_axis_return"),
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )