import streamlit as st
from utils.i18n import t
import plotly.express as px


def render_highs_chart(
    highs_df,
):

    st.markdown(f"### {t('highs_title')}")

    # Copia del DataFrame per la visualizzazione
    chart_df = highs_df.copy()

    # Traduzione dei mesi
    month_translation = {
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

    chart_df["Mese"] = chart_df["Mese"].replace(
        month_translation
    )

    fig_highs = px.bar(
        chart_df,
        x="Mese",
        y="NuoviMassimi",
        title=t("highs_chart_title"),
        text="NuoviMassimi",
        labels={
            "Mese": t("highs_axis_month"),
            "NuoviMassimi": t("highs_axis_count"),
        },
    )

    fig_highs.update_traces(
        textposition="outside",
        textfont_size=14,
        cliponaxis=False,
        marker_color="#2ca02c",
    )

    max_value = highs_df["NuoviMassimi"].max()

    fig_highs.update_layout(
        height=350,
        showlegend=False,
        yaxis_range=[
            0,
            max_value + 2,
        ],
    )

    st.plotly_chart(
        fig_highs,
        width="stretch",
    )