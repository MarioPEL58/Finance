import streamlit as st
import os

from services.parser import parse_portfolio
from services.market_data import (
    load_portfolio_prices,
)

from components.view_mode import render_view_mode

from services.seasonality import (
    build_monthly_dataframe,
    build_monthly_summary,
    build_cumulative_dataframe,
    build_new_highs_by_month,
    build_drawdown_dataframe,
    build_drawdown_statistics,
)
from services.monthly_statistics import build_monthly_statistics

from components.analysis_controls import (render_analysis_controls,)

from components.ytd_analysis import (render_ytd_analysis, render_ytd_content,)
from components.monthly_analysis import (render_monthly_analysis, render_monthly_content,)
from components.annual_highs_analysis import (render_annual_highs_analysis, render_annual_highs_content,)

from components.drawdown_chart import (render_drawdown_chart, render_drawdown_content,)
from components.rolling_returns import (render_rolling_returns, render_rolling_content,)
from components.benchmark_comparison import (render_benchmark_comparison,render_benchmark_comparison, render_benchmark_content,)
from components.montecarlo_analysis import (
    render_montecarlo_analysis,
    render_montecarlo_content,
)

from components.help_montecarlo import (
    render_help_montecarlo,
)
from components.portfolio_builder import (
    render_portfolio_builder,
)
from config.config import load_config

from utils.i18n import (
    init_language,
    t,
)
from utils.style import applica_stile_stampa

# -----------------------------------
# Configurazione
# -----------------------------------

CONFIG = load_config()

ENV = os.getenv("ENV", "DEV")

env_cfg = CONFIG["env"][ENV]

st.set_page_config(
    page_title=env_cfg["title"],
    page_icon=env_cfg["icon"],
    layout="wide",
)

# CSS dedicato alla stampa
applica_stile_stampa()

col_title, col_lang = st.columns(
    [5, 1],
    vertical_alignment="center",
)

with col_lang:
    LANG = init_language(CONFIG)

with col_title:
    st.title("📈 Seasonality YTD")
    st.caption(t("subtitle"))

# -----------------------------------
# Valuta del portafoglio
# -----------------------------------

base_currency = st.selectbox(
    t("currency"),
    ["EUR", "USD"],
    index=0,
    key="base_currency",
    help=t("currency_help"),
)

st.caption(
    t(
        "returns_currency",
        currency=base_currency,
    )
)
# --------------------------------------------------
# Input ticker / Portfolio Builder
# --------------------------------------------------

if "symbol_input" not in st.session_state:
    st.session_state["symbol_input"] = "MSFT"

with st.expander(
    f"🧩 {t('portfolio_builder')}",
    expanded=False,
):

    builder_formula = render_portfolio_builder()

    if builder_formula is not None:

        st.session_state["symbol_input"] = (
            builder_formula
        )

        st.rerun()

symbol = st.text_input(
    t("ticker"),
    key="symbol_input",
    help=t("ticker_help"),
).strip().upper()

if not symbol:
    st.info(t("ticker_empty"))
    st.stop()

st.caption(t("ticker_example"))

try:
    portfolio = parse_portfolio(symbol)
except ValueError as e:
    st.error(str(e))
    st.stop()
    
# Controllo portafoglio vuoto
if not portfolio:
    st.warning(t("portfolio_empty"))
    st.stop()

# --------------------------------------------------
# Download Yahoo
# --------------------------------------------------

if portfolio:

    try:

        with st.spinner(t("downloading")):

            close, weekly_tickers = load_portfolio_prices(
                portfolio,
                base_currency,
            )

    except ValueError as e:

        st.error(str(e))
        st.stop()

    if close.empty:

        st.error(
            t("ticker_not_found", ticker=symbol)
        )
        st.stop()

    st.caption(
        t(
            "common_history",
            start=f"{close.index[0]:%d/%m/%Y}",
            end=f"{close.index[-1]:%d/%m/%Y}",
        )
    )

    st.markdown(
        f"<h2 style='text-align: center;'>"
        f"{t('analysis_section_title')}"
        f"</h2>",
        unsafe_allow_html=True,
    )


    # --------------------------------------------------
    # Preparazione dati per tutte le analisi
    # --------------------------------------------------    
    monthly_df = build_monthly_dataframe(close)
    monthly_stats = build_monthly_statistics(monthly_df)
    summary = build_monthly_summary(monthly_df)
    cumulative_df = build_cumulative_dataframe(close)
    highs_df = build_new_highs_by_month(close)
    drawdown_df = build_drawdown_dataframe(close)
    drawdown_stats = build_drawdown_statistics(close,drawdown_df,)

    # --------------------------------------------------
    # Modalità di visualizzazione
    # --------------------------------------------------
    view_mode = render_view_mode()


    if view_mode == "vertical":

        # -----------------------------------
        # Modalità Report
        # -----------------------------------
        render_analysis_controls()

        render_ytd_analysis(
            close=close,
            portfolio=portfolio,
            symbol=symbol,
        )
        # -----------------------------------
        # grafico nuovi massimi
        # -----------------------------------
        render_annual_highs_analysis(
            highs_df=highs_df,
            close=close,
        )

        render_monthly_analysis(
            monthly_df=monthly_df,
            cumulative_df=cumulative_df,
            summary=summary,
            monthly_stats=monthly_stats,
        )

        render_drawdown_chart(drawdown_df,drawdown_stats,)
        render_rolling_returns(close)
        render_benchmark_comparison(
            portfolio_close=close,
            base_currency=base_currency,
            portfolio=portfolio,
        )

        # -----------------------------------
        # Block Bootstrap Monte Carlo
        # -----------------------------------
        render_montecarlo_analysis(
            close=close,
            symbol=symbol,
            base_currency=base_currency,
            weekly_tickers=weekly_tickers,
        )
    else:

        # -----------------------------------
        # Modalità Navigazione
        # -----------------------------------

        analysis_labels = {
            "ytd": t("ytd_analysis_title"),
            "monthly": t("monthly_analysis_title"),
            "highs": t("annual_highs_analysis_title"),
            "drawdown": t("drawdown_title"),
            "rolling": t("rolling_title"),
            "benchmark": t("benchmark_title"),
            "montecarlo": f"🎲 {t('bootstrap_title')}",
        }

        selected_analysis = st.segmented_control(
            t("select_analysis"),
            options=["ytd", "monthly", "highs", "drawdown", "rolling", "benchmark", "montecarlo"],
            default="ytd",
            selection_mode="single",
            required=True,
            format_func=lambda x: analysis_labels[x],
            key="selected_analysis_widget",
        )

        if selected_analysis == "ytd":

            render_ytd_content(
                close=close,
                portfolio=portfolio,
                symbol=symbol,
            )

        elif selected_analysis == "monthly":

            render_monthly_content(
                monthly_df=monthly_df,
                cumulative_df=cumulative_df,
                summary=summary,
                monthly_stats=monthly_stats,
            )
        elif selected_analysis == "highs":

            render_annual_highs_content(
                highs_df=highs_df,
                close=close,
            )
        elif selected_analysis == "drawdown":

            render_drawdown_content(
                drawdown_df=drawdown_df,
                stats=drawdown_stats,
            )
        elif selected_analysis == "rolling":

            render_rolling_content(close)

        elif selected_analysis == "benchmark":

            render_benchmark_content(
                portfolio_close=close,
                base_currency=base_currency,
                portfolio=portfolio,
            )
            
        elif selected_analysis == "montecarlo":

            render_montecarlo_content(
                close=close,
                symbol=symbol,
                base_currency=base_currency,
                weekly_tickers=weekly_tickers,
            )