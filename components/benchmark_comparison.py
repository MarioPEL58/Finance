import streamlit as st
import plotly.graph_objects as go
import pandas as pd

from services.benchmark import (
    download_benchmark,
    align_benchmark_series,
    normalize_benchmark_series,
    calculate_benchmark_statistics,
    calculate_benchmark_risk,
    calculate_benchmark_volatility,
)

from utils.i18n import t


# --------------------------------------------------
# Cache download benchmark
# --------------------------------------------------

@st.cache_data(ttl=3600)
def get_cached_benchmark(ticker, base_currency):

    return download_benchmark(
        ticker=ticker,
        base_currency=base_currency,
    )

# --------------------------------------------------
# Filtro temporale benchmark
# --------------------------------------------------

def filter_benchmark_period(
    aligned_df: pd.DataFrame,
    period: str,
) -> pd.DataFrame:

    if aligned_df.empty or period == "MAX":
        return aligned_df.copy()

    years = {
        "1Y": 1,
        "3Y": 3,
        "5Y": 5,
        "10Y": 10,
    }[period]

    end_date = aligned_df.index.max()

    start_date = end_date - pd.DateOffset(
        years=years
    )

    return aligned_df.loc[
        aligned_df.index >= start_date
    ].copy()
# --------------------------------------------------
# Confronto benchmark
# --------------------------------------------------

def render_benchmark_comparison(
    portfolio_close,
    base_currency,
    portfolio,
):
    # Nome della serie principale nella legenda
    if len(portfolio) == 1:
        portfolio_label = portfolio[0][0]
    else:
        portfolio_label = t("benchmark_portfolio")

    with st.expander(
        t("benchmark_title"),
        expanded=False,
        key="exp_benchmark",
        on_change="rerun",
    ):

        # -----------------------------------
        # Input benchmark
        # -----------------------------------

        benchmark_ticker = st.text_input(
            t("benchmark_ticker"),
            value="SPY",
            key="benchmark_ticker_input",
            help=t("benchmark_ticker_help"),
        ).strip().upper()

        if not benchmark_ticker:

            st.info(
                t("benchmark_enter_ticker")
            )

            return

        # -----------------------------------
        # Download benchmark
        # -----------------------------------

        try:

            with st.spinner(
                t("benchmark_downloading")
            ):

                benchmark_close = get_cached_benchmark(
                    benchmark_ticker,
                    base_currency,
                )

        except Exception as e:

            st.error(
                t(
                    "benchmark_download_error",
                    error=str(e),
                )
            )

            return

        # -----------------------------------
        # Allineamento
        # -----------------------------------

        aligned_df = align_benchmark_series(
            portfolio_close,
            benchmark_close,
        )

        if aligned_df.empty:

            st.warning(
                t("benchmark_no_common_history")
            )

            return
        # -----------------------------------
        # Selettore periodo benchmark
        # -----------------------------------

        period_options = ["1Y", "3Y", "5Y", "10Y", "MAX"]

        end_date = aligned_df.index.max()
        first_date = aligned_df.index.min()

        available_periods = ["MAX"]

        for period_label, years in [
            ("1Y", 1),
            ("3Y", 3),
            ("5Y", 5),
            ("10Y", 10),
        ]:

            start_date = end_date - pd.DateOffset(
                years=years
            )

            if first_date <= start_date:
                available_periods.append(period_label)

        # Stato persistente
        if (
            st.session_state.get("benchmark_period_saved")
            not in available_periods
        ):
            st.session_state["benchmark_period_saved"] = "MAX"

        selected_period = st.pills(
            t("benchmark_period"),
            options=[
                p for p in period_options
                if p in available_periods
            ],
            default="MAX",
            selection_mode="single",
            key="benchmark_period_widget",
        )

        if selected_period is None:
            selected_period = "MAX"


        st.session_state["benchmark_period_saved"] = selected_period

        # Applica il filtro
        aligned_df = filter_benchmark_period(
            aligned_df,
            selected_period,
        )
        # -----------------------------------
        # Normalizzazione
        # -----------------------------------

        normalized_df = normalize_benchmark_series(
            aligned_df
        )

        stats = calculate_benchmark_statistics(
            normalized_df
        )
        risk_stats = calculate_benchmark_risk(
            normalized_df
        )
        volatility_stats = calculate_benchmark_volatility(
            normalized_df
        )
        if not stats:

            st.warning(
                t("benchmark_insufficient_history")
            )

            return

        # -----------------------------------
        # Periodo comune
        # -----------------------------------

        period = stats["period"]

        st.caption(
            t(
                "benchmark_common_period",
                start=period["start"].strftime("%d/%m/%Y"),
                end=period["end"].strftime("%d/%m/%Y"),
                observations=period["observations"],
            )
        )

        # -----------------------------------
        # KPI
        # -----------------------------------

        portfolio_stats = stats["Portfolio"]
        benchmark_stats = stats["Benchmark"]

        c1, c2, c3 = st.columns(3)

        with c1:

            st.metric(
                t("benchmark_portfolio_return"),
                f"{portfolio_stats['cumulative_return']:+.2f}%",
            )

        with c2:

            st.metric(
                t("benchmark_reference_return"),
                f"{benchmark_stats['cumulative_return']:+.2f}%",
            )

        with c3:

            st.metric(
                t("benchmark_outperformance"),
                f"{stats['outperformance']:+.2f} pp",
            )

        c4, c5 = st.columns(2)

        with c4:

            st.metric(
                t("benchmark_portfolio_cagr"),
                f"{portfolio_stats['cagr']:+.2f}%",
            )

        with c5:

            st.metric(
                t("benchmark_reference_cagr"),
                f"{benchmark_stats['cagr']:+.2f}%",
            )
        # -----------------------------------
        # KPI di rischio
        # -----------------------------------

        st.markdown(
            f"#### {t('benchmark_risk_title')}"
        )

        if risk_stats:

            risk_portfolio = risk_stats["Portfolio"]
            risk_benchmark = risk_stats["Benchmark"]

            c1, c2, c3 = st.columns(3)

            with c1:
                st.metric(
                    t("benchmark_portfolio_mdd"),
                    f"{risk_portfolio['max_drawdown']:.2f}%",
                )

            with c2:
                st.metric(
                    t("benchmark_reference_mdd"),
                    f"{risk_benchmark['max_drawdown']:.2f}%",
                )

            with c3:

                correlation = risk_stats["correlation"]

                correlation_text = (
                    f"{correlation:.3f}"
                    if pd.notna(correlation)
                    else "N/A"
                )

                st.metric(
                    t("benchmark_correlation"),
                    correlation_text,
                )
            # -----------------------------------
            # KPI volatilità annualizzata
            # -----------------------------------

            c1, c2 = st.columns(2)

            if volatility_stats:

                portfolio_volatility = (
                    volatility_stats["Portfolio"]["volatility"]
                )

                benchmark_volatility = (
                    volatility_stats["Benchmark"]["volatility"]
                )

                portfolio_volatility_text = (
                    f"{portfolio_volatility:.2f}%"
                )

                benchmark_volatility_text = (
                    f"{benchmark_volatility:.2f}%"
                )

            else:

                portfolio_volatility_text = "N/A"
                benchmark_volatility_text = "N/A"

            with c1:

                st.metric(
                    t("benchmark_portfolio_volatility"),
                    portfolio_volatility_text,
                )

            with c2:

                st.metric(
                    t("benchmark_reference_volatility"),
                    benchmark_volatility_text,
                )

        else:

            st.info(
                t("benchmark_risk_unavailable")
            )
        # -----------------------------------
        # Grafico comparativo
        # -----------------------------------

        fig = go.Figure()

        fig.add_trace(
            go.Scatter(
                x=normalized_df.index,
                y=normalized_df["Portfolio"],
                mode="lines",
                name=portfolio_label,
                line=dict(
                    color="#4472C4",
                    width=2,
                ),
            )
        )

        fig.add_trace(
            go.Scatter(
                x=normalized_df.index,
                y=normalized_df["Benchmark"],
                mode="lines",
                name=benchmark_ticker,
                line=dict(
                    color="#FF9800",
                    width=2,
                ),
            )
        )

        fig.update_layout(
            title=t("benchmark_chart_title"),
            xaxis_title=t("benchmark_axis_date"),
            yaxis_title=t("benchmark_axis_value"),
            height=500,
            hovermode="x unified",
            showlegend=True,
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )