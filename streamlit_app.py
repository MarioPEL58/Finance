import streamlit as st
import os
import pandas as pd
import yfinance as yf
# import plotly.express as px

from services.parser import parse_portfolio
from services.yahoo import get_ticker_name
from services.market_data import (
    detect_price_frequency
)
from services.seasonality import (
    build_ytd_dataframe,
    build_monthly_dataframe,
    color_monthly_table,
    build_monthly_summary,
    build_cumulative_dataframe,
    build_new_highs_by_month,
    build_drawdown_dataframe,
    build_drawdown_statistics,
)
from services.monthly_statistics import build_monthly_statistics

from services.bootstrap import (
    simulate_block_bootstrap
)
from components.partial_performance import (render_partial_performance,)
from components.ytd_chart import (render_ytd_chart)
from components.highs_chart import render_highs_chart
from components.highs_scatter import (render_highs_scatter,)
from components.kpi import render_kpi
from components.render_table import (
    render_historical_table,
    render_monthly_heatmap,
    render_monthly_statistics,
)
from components.drawdown_chart import render_drawdown_chart
from components.rolling_returns import (render_rolling_returns,)
from components.benchmark_comparison import (render_benchmark_comparison,)

from components.bootstrap_chart import (
    render_bootstrap_chart,
    render_bootstrap_paths,
)
from components.help_montecarlo import (
    render_help_montecarlo,
)
from services.currency import convert_currency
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
    f"🦋 {t('portfolio_builder')}",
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
# Barra mesi
# --------------------------------------------------

months = [
    (t("jan"), 1),
    (t("feb"), 2),
    (t("mar"), 3),
    (t("apr"), 4),
    (t("may"), 5),
    (t("jun"), 6),
    (t("jul"), 7),
    (t("aug"), 8),
    (t("sep"), 9),
    (t("oct"), 10),
    (t("nov"), 11),
    (t("dec"), 12),
]

if "selected_month" not in st.session_state:
    st.session_state.selected_month = 12

st.markdown(f"### {t('month')}")

selected_month = st.session_state.selected_month

cols = st.columns(12)

for col, (label, month_num) in zip(cols, months):

    with col:

        if st.button(
            label,
            key=f"month_{month_num}",
            use_container_width=True,
            type="primary" if month_num == selected_month else "secondary",
        ):
            st.session_state.selected_month = month_num
            st.rerun()

selected_month = st.session_state.selected_month

selected_month_label = next(
    label
    for label, month_num in months
    if month_num == selected_month
)

st.caption(t("selected_month",month=selected_month_label,))


# --------------------------------------------------
# Download Yahoo
# --------------------------------------------------

if portfolio:
    with st.spinner(t("downloading")):

        weighted_series = []
        weekly_tickers = []
        
        for ticker, weight in portfolio:
        
            close = yf.download(
                ticker,
                period="max",
                auto_adjust=True,
                progress=False,
            )["Close"]
        
            if isinstance(close, pd.DataFrame):
                close = close.iloc[:, 0]
        
            if close.empty:
        
                st.error(
                     t("ticker_not_found",ticker=ticker,)
                )
        
                st.stop()
            # -----------------------------------
            # Conversione automatica in EUR
            # -----------------------------------

            try:
                close = convert_currency(
                    close,
                    ticker,
                    base_currency,
                )

            except ValueError as e:
                st.error(str(e))
                st.stop()

            # -----------------------------------
            # Controllo frequenza quotazioni
            # -----------------------------------

            frequency_info = detect_price_frequency(
                close
            )

            if frequency_info["frequency"] == "Settimanale":

                weekly_tickers.append(
                    (
                        ticker,
                        frequency_info["median_gap"],
                    )
                )
            close = close / close.iloc[0]
        
            weighted_series.append(
                close * weight
            )
        
        portfolio_df = pd.concat(
            weighted_series,
            axis=1,
            sort=True,
        )

        # Conserva l'ultimo prezzo noto
        # per un massimo di 5 osservazioni
        portfolio_df = portfolio_df.ffill(
            limit=5
        )

        portfolio_df = portfolio_df.dropna()
        
        close = portfolio_df.sum(
            axis=1
        )

        st.caption(
            t(
                "common_history",
                start=f"{close.index[0]:%d/%m/%Y}",
                end=f"{close.index[-1]:%d/%m/%Y}",
            )
        )
        
    if close.empty:
        st.error(t("ticker_not_found", ticker=symbol))

    else:
        results_df = build_ytd_dataframe(
            close,
            selected_month
        )
        
        monthly_df = build_monthly_dataframe(close)
        monthly_stats = build_monthly_statistics(monthly_df)
        summary = build_monthly_summary(monthly_df)
        cumulative_df = build_cumulative_dataframe(close)
        highs_df = build_new_highs_by_month(close)
        drawdown_df = build_drawdown_dataframe(close)
        drawdown_stats = build_drawdown_statistics(close,drawdown_df,)

        if results_df.empty:
            st.warning(
                t(
                    "insufficient_history",
                    start=f"{close.index[0]:%d/%m/%Y}",
                )
            )
            render_partial_performance(close)
        else:

            # -----------------------------------
            # KPI
            # -----------------------------------
            avg_perf = render_kpi(
                results_df,
                close
            )

            # -----------------------------------
            # Grafico
            # -----------------------------------

            results_df["Colore"] = results_df["Performance"].apply(
                lambda x: "green" if x >= 0 else "red"
            )
            
            if len(portfolio) == 1:

                ticker = portfolio[0][0]

                title_name = (
                    f"{ticker} - "
                    f"{get_ticker_name(ticker)}"
                )

            elif len(portfolio) <= 3:
                title_name = symbol
            else:
                title_name = t("portfolio_name",count=len(portfolio),)

            render_ytd_chart(
                results_df,
                title_name,
                selected_month_label,
                avg_perf,
            )
            # -----------------------------------
            # Tabella storico anni
            # -----------------------------------
            render_historical_table(results_df)

            # -----------------------------------
            # grafico nuovi massimi
            # -----------------------------------
            render_highs_chart(highs_df)
            render_highs_scatter(close)

            render_monthly_heatmap(
                monthly_df,
                cumulative_df,
                summary,
            )
            render_monthly_statistics(monthly_stats)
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
            daily_returns = close.pct_change().dropna()

            st.markdown(f"### {t('bootstrap_title')}")

            # -----------------------------------
            # Warning cumulativo
            # -----------------------------------

            if weekly_tickers:

                ticker_list = ", ".join(
                    f"{ticker} ({gap:.0f} {t('days_label')})"
                    for ticker, gap in weekly_tickers
                )

                st.warning(
                    t(
                        "weekly_warning",
                        tickers=ticker_list,
                    )
                )

            render_help_montecarlo()

            n_simulations = st.number_input(
                t("simulations"),
                min_value=100,
                max_value=20000,
                value=5000,
                step=500,
                help=t("mc_help_simulations"),
            )

            block_size = st.number_input(
                t("block_size"),
                min_value=1,
                max_value=252,
                value=20,
                step=1,
                help=t("mc_help_blocks"),
            )

            n_days = st.number_input(
                t("horizon"),
                min_value=20,
                max_value=2520,
                value=252,
                step=20,
                help=t("mc_help_horizon"),
            )
            years_simulated = n_days / 252

            st.caption(
                t(
                    "simulation_summary",
                    days=n_days,
                    years=years_simulated,
                    blocks=block_size,
                    simulations=n_simulations,
                )
            )

            # -----------------------------------
            # Block Bootstrap Monte Carlo
            # -----------------------------------

            # Identifica i dati e i parametri della simulazione
            bootstrap_signature = (
                symbol,
                base_currency,
                close.index[0],
                close.index[-1],
                len(close),
                # float(close.iloc[-1]),
                int(n_simulations),
                int(block_size),
                int(n_days),
            )

            # Recupera la simulazione precedente
            bootstrap_result = st.session_state.get(
                "bootstrap_result"
            )

            # Se cambiano ticker, dati o parametri,
            # non mostrare risultati della vecchia simulazione
            if (
                bootstrap_result is not None
                and bootstrap_result["signature"] != bootstrap_signature
            ):
                # st.warning(
                #     "DEBUG: la firma Bootstrap è cambiata"
                # )

                # st.write(
                #     "Firma precedente:",
                #     bootstrap_result["signature"]
                # )

                # st.write(
                #     "Firma attuale:",
                #     bootstrap_signature
                # )

                st.session_state["bootstrap_result"] = None

            # -----------------------------------
            # Avvio simulazione
            # -----------------------------------

            if st.button(
                t("run_simulation"),
                type="primary",
            ):

                try:

                    with st.spinner(
                        t("simulation_running")
                    ):

                        paths_df, final_returns = simulate_block_bootstrap(
                            close=close,
                            n_simulations=int(n_simulations),
                            block_size=int(block_size),
                            n_days=int(n_days),
                        )

                    # Salva i risultati
                    st.session_state["bootstrap_result"] = {
                        "signature": bootstrap_signature,
                        "paths_df": paths_df,
                        "final_returns": final_returns,
                        "n_days": int(n_days),
                    }

                    st.success(t("simulation_completed"))

                except ValueError as e:

                    st.error(str(e))

            # -----------------------------------
            # Visualizzazione persistente
            # -----------------------------------

            bootstrap_result = st.session_state.get(
                "bootstrap_result"
            )

            if bootstrap_result is not None:

                render_bootstrap_chart(
                    bootstrap_result["final_returns"],
                    n_days=bootstrap_result["n_days"],
                )
                render_bootstrap_paths(
                    bootstrap_result["paths_df"]
                )