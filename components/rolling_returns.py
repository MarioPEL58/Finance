import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from services.seasonality import build_rolling_returns
from utils.i18n import t


# --------------------------------------------------
# Stato dei controlli
# --------------------------------------------------

def save_rolling_years():
    st.session_state["rolling_years_saved"] = (
        st.session_state["rolling_years_widget"]
    )


def save_rolling_return_type():
    st.session_state["rolling_return_type_saved"] = (
        st.session_state["rolling_return_type_widget"]
    )


# --------------------------------------------------
# Rolling Returns
# --------------------------------------------------

def render_rolling_returns(close):

    if close is None or close.empty:
        return

    prices = pd.to_numeric(
        close,
        errors="coerce",
    ).dropna().sort_index()

    if len(prices) < 2:
        return

    with st.expander(
        t("rolling_title"),
        expanded=False,
    ):

        # -----------------------------------
        # Orizzonti disponibili
        # -----------------------------------

        available_years = []

        for years in range(1, 21):

            result = build_rolling_returns(
                prices,
                years=years,
                annualized=False,
            )

            if not result.empty:
                available_years.append(years)

        if not available_years:

            st.warning(
                t("rolling_insufficient_history")
            )

            return

        max_years = max(available_years)

        st.caption(
            t(
                "rolling_available",
                years=max_years,
            )
        )

        # -----------------------------------
        # Stato persistente
        # -----------------------------------

        if "rolling_years_saved" not in st.session_state:
            st.session_state["rolling_years_saved"] = min(
                3,
                max_years,
            )

        if (
            st.session_state["rolling_years_saved"]
            not in available_years
        ):
            st.session_state["rolling_years_saved"] = (
                available_years[0]
            )

        if "rolling_return_type_saved" not in st.session_state:
            st.session_state["rolling_return_type_saved"] = (
                "annualized"
            )

        # Ripristino prima della creazione dei widget
        st.session_state["rolling_years_widget"] = (
            st.session_state["rolling_years_saved"]
        )

        st.session_state["rolling_return_type_widget"] = (
            st.session_state["rolling_return_type_saved"]
        )

        # -----------------------------------
        # Selettori
        # -----------------------------------

        c1, c2 = st.columns(2)

        with c1:

            years = st.selectbox(
                t("rolling_years"),
                options=available_years,
                key="rolling_years_widget",
                on_change=save_rolling_years,
            )

        with c2:

            return_type = st.radio(
                t("rolling_return_type"),
                options=["cumulative", "annualized"],
                horizontal=True,
                format_func=lambda x: (
                    t("rolling_cumulative")
                    if x == "cumulative"
                    else t("rolling_annualized")
                ),
                key="rolling_return_type_widget",
                on_change=save_rolling_return_type,
            )

        annualized = return_type == "annualized"

        # -----------------------------------
        # Calcolo Rolling Returns
        # -----------------------------------

        rolling = build_rolling_returns(
            prices,
            years=years,
            annualized=annualized,
        )

        if rolling.empty:

            st.warning(
                t("rolling_insufficient_history")
            )

            return

        # -----------------------------------
        # Statistiche
        # -----------------------------------

        avg = rolling.mean()
        median = rolling.median()
        minimum = rolling.min()
        maximum = rolling.max()

        positive_pct = (
            (rolling > 0).mean() * 100
        )

        n_windows = len(rolling)

        # -----------------------------------
        # KPI
        # -----------------------------------

        c1, c2, c3 = st.columns(3)
        c4, c5, c6 = st.columns(3)

        with c1:
            st.metric(
                t("rolling_average"),
                f"{avg:+.2f}%",
            )

        with c2:
            st.metric(
                t("rolling_median"),
                f"{median:+.2f}%",
            )

        with c3:
            st.metric(
                t("rolling_minimum"),
                f"{minimum:+.2f}%",
            )

        with c4:
            st.metric(
                t("rolling_maximum"),
                f"{maximum:+.2f}%",
            )

        with c5:
            st.metric(
                t("rolling_positive"),
                f"{positive_pct:.1f}%",
            )

        with c6:
            st.metric(
                t("rolling_windows"),
                str(n_windows),
            )

        # -----------------------------------
        # Grafico storico
        # -----------------------------------

        fig = go.Figure()

        fig.add_trace(
            go.Scatter(
                x=rolling.index,
                y=rolling.values,
                mode="lines",
                name=t("rolling_legend"),
                line=dict(
                    color="#4472C4",
                    width=2,
                ),
                hovertemplate=(
                    "%{x|%d/%m/%Y}<br>"
                    "%{y:+.2f}%"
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
            title=t(
                "rolling_chart_title",
                years=years,
            ),
            xaxis_title=t("rolling_axis_date"),
            yaxis_title=t("rolling_axis_return"),
            height=450,
            showlegend=False,
            hovermode="x unified",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        # -----------------------------------
        # Informazioni
        # -----------------------------------

        st.caption(
            t(
                "rolling_summary",
                years=years,
                windows=n_windows,
            )
        )
        # -----------------------------------
        # Help metodologico Rolling Returns
        # -----------------------------------

        with st.expander(
            t("rolling_help_title"),
            expanded=False,
        ):
            st.markdown(
                t("rolling_help_text")
            )