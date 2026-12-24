import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from utils.i18n import t
import numpy as np
from datetime import date


# --------------------------------------------------
# Calcolo nuovi massimi e performance annuali
# --------------------------------------------------

def build_highs_scatter_dataframe(close):

    if close is None or close.empty:
        return pd.DataFrame()

    close = close.dropna().sort_index()

    records = []

    for year, yearly in close.groupby(close.index.year):

        # -----------------------------------
        # Esclude anni incompleti
        # -----------------------------------

        if yearly.index[0].month != 1:
            continue

        if yearly.index[-1].month != 12:
            continue

        if len(yearly) < 150:
            continue

        # -----------------------------------
        # Performance annuale
        # -----------------------------------

        annual_return = (
            yearly.iloc[-1] / yearly.iloc[0] - 1
        ) * 100

        # -----------------------------------
        # Nuovi massimi annuali
        # -----------------------------------

        previous_max = yearly.cummax().shift(1)

        new_highs = (
            yearly > previous_max
        ).fillna(False)

        n_highs = int(new_highs.sum())

        records.append({
            "Anno": year,
            "Performance": annual_return,
            "Nuovi massimi": n_highs,
        })

    return pd.DataFrame(records)


# --------------------------------------------------
# Grafico scatter
# --------------------------------------------------

def render_highs_scatter(close):

    df = build_highs_scatter_dataframe(close)

    if df.empty:
        st.info(t("scatter_no_data"))
        return

    st.markdown(f"### {t('scatter_title')}")

    show_years = st.toggle(
        t("scatter_show_years"),
        value=False,
        key="highs_scatter_show_years",
    )

    fig = go.Figure()

    # -----------------------------------
    # Punti annuali
    # -----------------------------------

    for _, row in df.iterrows():

# -----------------------------------
# Colore punti
# -----------------------------------

        is_current_year = (
            int(row["Anno"]) == date.today().year
        )

        if is_current_year:

            color = (
                "#89FF14"
                if row["Performance"] >= 0
                else "#FF1744"
            )

        else:

            color = (
                "#117A3D"
                if row["Performance"] >= 0
                else "#E74C3C"
            )

        performance_label = f"{row['Performance']:+.2f}%"
        fig.add_trace(
            go.Scatter(
                x=[row["Nuovi massimi"]],
                y=[row["Performance"]],
                mode="markers+text" if show_years else "markers",
                text=[str(int(row["Anno"]))] if show_years else None,
                textposition="top center",
                marker=dict(
                    size=12,
                    color=color,
                    line=dict(
                        color="white",
                        width=1,
                    ),
                ),
                customdata=[[
                    int(row["Anno"]),
                    performance_label,
                    int(row["Nuovi massimi"]),
                ]],
                # hovertemplate=(
                #     "<b>Anno %{customdata[0]}</b><br>"
                #     "Performance: %{customdata[1]}%<br>"
                #     "Nuovi massimi: %{customdata[2]}"
                #     "<extra></extra>"
                # ),
                hovertemplate=(
                    f"<b>{t('scatter_hover_year')} %{{customdata[0]}}</b><br>"
                    f"{t('scatter_hover_return')}: %{{customdata[1]}}<br>"
                    f"{t('scatter_hover_highs')}: %{{customdata[2]}}"
                    "<extra></extra>"
                ),
                showlegend=False,
            )
        )
    # -----------------------------------
    # Linea di tendenza lineare
    # -----------------------------------

    x = df["Nuovi massimi"].to_numpy(dtype=float)
    y = df["Performance"].to_numpy(dtype=float)

    # Servono almeno due anni con valori X differenti
    if len(df) >= 2 and np.unique(x).size >= 2:

        # Regressione lineare
        slope, intercept = np.polyfit(x, y, 1)

        # Estremi della linea
        x_trend = np.array([
            x.min(),
            x.max(),
        ])

        y_trend = slope * x_trend + intercept

        fig.add_trace(
            go.Scatter(
                x=x_trend,
                y=y_trend,
                mode="lines",
                name=t("scatter_trend_line"),
                line=dict(
                    color="#00BFFF",
                    width=2,
                    dash="dash",
                ),
                hovertemplate=(
                    f"{t('scatter_trend_hover')}: %{{y:.2f}}%"
                    "<extra></extra>"
                ),
            )
        )
    # -----------------------------------
    # Linea rendimento zero
    # -----------------------------------

    fig.add_hline(
        y=0,
        line_dash="dash",
        line_color="gray",
    )

    # -----------------------------------
    # Layout
    # -----------------------------------

    fig.update_layout(
        xaxis_title=t("scatter_axis_x"),
        yaxis_title=t("scatter_axis_y"),
        height=550,
        hovermode="closest",
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )