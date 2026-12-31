import streamlit as st
import plotly.graph_objects as go

from utils.i18n import t
from config import UI_CHART_STYLE


def render_drawdown_chart(drawdown_df, stats):

    if (
        drawdown_df is None
        or drawdown_df.empty
        or stats is None
    ):
        return

    # -----------------------------------
    # KPI
    # -----------------------------------


    with st.expander(
        t("drawdown_title"),
        expanded=False,
        key="exp_drawdown",
        on_change="rerun",
    ):

        # -----------------------------------
        # KPI Drawdown
        # -----------------------------------

        c1, c2, c3, c4, c5, c6 = st.columns(6)

        with c1:
            st.metric(
                t("drawdown_max"),
                f"{stats['max_drawdown']:.2f}%",
            )

        with c2:
            st.metric(
                t("drawdown_current"),
                f"{stats['current_drawdown']:.2f}%",
            )

        with c3:
            st.metric(
                t("drawdown_12m"),
                f"{stats['max_drawdown_12m']:.2f}%",
            )

        with c4:
            recovery = stats["max_recovery_days"]

            st.metric(
                t("drawdown_recovery"),
                (
                    f"{recovery} {t('drawdown_days')}"
                    if recovery > 0
                    else t("drawdown_na")
                ),
            )

        with c5:
            st.metric(
                t("drawdown_duration"),
                f"{stats['current_duration']} {t('drawdown_days')}",
            )

        with c6:
            last_recovery = stats["last_recovery_days"]

            st.metric(
                t("drawdown_last_recovery"),
                (
                    f"{last_recovery} {t('drawdown_days')}"
                    if last_recovery is not None
                    else t("drawdown_na")
                ),
            )

        # -----------------------------------
        # Grafico storico
        # -----------------------------------

        fig = go.Figure()

        fig.add_trace(
            go.Scatter(
                x=drawdown_df.index,
                y=drawdown_df["Drawdown"],
                mode="lines",
                fill="tozeroy",
                line=dict(
                    color=UI_CHART_STYLE["color_negative"],
                    width=2,
                ),
                fillcolor="rgba(214,39,40,0.20)",
                name=t("drawdown_legend"),
                hovertemplate=(
                    "%{x|%d/%m/%Y}<br>"
                    "%{y:.2f}%"
                    "<extra></extra>"
                ),
            )
        )
        # -----------------------------------
        # Punti significativi del Drawdown
        # -----------------------------------

        points = [
            (
                stats["max_drawdown_date"],
                stats["max_drawdown"],
                "#FF1744",
                t("drawdown_point_max"),
            ),
            (
                stats["max_drawdown_12m_date"],
                stats["max_drawdown_12m"],
                "#FF9800",
                t("drawdown_point_12m"),
            ),
            (
                stats["current_drawdown_date"],
                stats["current_drawdown"],
                "#00BFFF",
                t("drawdown_point_current"),
            ),
        ]

        for point_date, point_value, color, label in points:

            fig.add_trace(
                go.Scatter(
                    x=[point_date],
                    y=[point_value],
                    mode="markers",
                    marker=dict(
                        size=12,
                        color=color,
                        line=dict(
                            color="white",
                            width=1,
                        ),
                    ),
                    name=label,
                    hovertemplate=(
                        f"<b>{label}</b><br>"
                        "%{x|%d/%m/%Y}<br>"
                        "%{y:.2f}%"
                        "<extra></extra>"
                    ),
                )
            )
        fig.add_hline(
            y=0,
            line_color="gray",
            line_width=1,
        )

        fig.update_layout(
            title=t("drawdown_chart_title"),
            xaxis_title=t("drawdown_axis_date"),
            yaxis_title=t("drawdown_axis_value"),
            height=450,
            showlegend=True,
            hovermode="x unified",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )
        # -----------------------------------
        # Help metodologico Drawdown
        # -----------------------------------

        with st.expander(
            t("drawdown_help_title"),
            expanded=False,
        ):
            st.markdown(
                t("drawdown_help_text")
            )