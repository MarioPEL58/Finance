import streamlit as st
import pandas as pd
import plotly.express as px

from utils.i18n import t


def render_partial_performance(close):

    if close is None or close.empty:
        return

    # Preparazione dati
    prices = close.dropna().sort_index()

    if len(prices) < 2:
        return

    start_date = prices.index[0]
    end_date = prices.index[-1]

    n_observations = len(prices)

    # Rendimento cumulato del periodo
    cumulative_return = (
        prices.iloc[-1] / prices.iloc[0] - 1
    ) * 100

    # Serie dei rendimenti cumulati
    performance = (
        prices / prices.iloc[0] - 1
    ) * 100

    # -----------------------------------
    # Informazioni
    # -----------------------------------

    st.markdown(
        f"### {t('partial_title')}"
    )

    st.caption(
        t(
            "partial_period",
            start=start_date.strftime("%d/%m/%Y"),
            end=end_date.strftime("%d/%m/%Y"),
            observations=n_observations,
        )
    )

    st.metric(
        t("partial_return"),
        f"{cumulative_return:+.2f}%"
    )

    # -----------------------------------
    # Grafico
    # -----------------------------------

    chart_df = pd.DataFrame({
        "Date": performance.index,
        "Return": performance.values,
    })

    fig = px.line(
        chart_df,
        x="Date",
        y="Return",
        labels={
            "Date": t("partial_axis_date"),
            "Return": t("partial_axis_return"),
        },
    )

    fig.add_hline(
        y=0,
        line_dash="dash",
        line_color="gray",
    )

    fig.update_layout(
        height=400,
        showlegend=False,
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )