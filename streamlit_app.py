import streamlit as st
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
)

from services.bootstrap import (
    simulate_block_bootstrap
)
from components.ytd_chart import (render_ytd_chart)
from components.highs_chart import render_highs_chart
from components.highs_scatter import (render_highs_scatter,)
from components.kpi import render_kpi
from components.render_table import (
    render_historical_table,
    render_monthly_heatmap,
)
from components.bootstrap_chart import (
    render_bootstrap_chart,
    render_bootstrap_paths,
)
from components.help_montecarlo import (
    render_help_montecarlo,
    HELP_SIMULATIONS,
    HELP_BLOCK_SIZE,
    HELP_HORIZON,
)
from services.currency import convert_currency
from components.portfolio_builder import (
    render_portfolio_builder,
)
# --------------------------------------------------
# Config
# --------------------------------------------------

st.set_page_config(
    page_title="Seasonality YTD",
    layout="wide",
)

st.title("📈 Seasonality YTD")

# -----------------------------------
# Valuta del portafoglio
# -----------------------------------

base_currency = st.selectbox(
    "Valuta del portafoglio",
    ["EUR", "USD"],
    index=0,
    key="base_currency",
    help="Valuta utilizzata per calcolare i rendimenti.",
)
st.caption(
    f"Rendimenti calcolati in {base_currency}"
)
# --------------------------------------------------
# Input ticker / Portfolio Builder
# --------------------------------------------------

if "symbol_input" not in st.session_state:
    st.session_state["symbol_input"] = "MSFT"

with st.expander(
    "🦋 Portfolio Builder",
    expanded=False,
):

    builder_formula = render_portfolio_builder()

    if builder_formula is not None:

        st.session_state["symbol_input"] = (
            builder_formula
        )

        st.rerun()


symbol = st.text_input(
    "Ticker / Formula",
    key="symbol_input",
    help="""
    Inserisci un ticker singolo o una formula di portafoglio.
    """
).strip().upper()

if not symbol:
    st.info("Inserisci un ticker o una formula di portafoglio.")
    st.stop()

st.caption(
    "Esempio: MSFT | 60% CSSPX.MI + 20% EIMI.MI + 20% AGGH.MI"
)
try:
    portfolio = parse_portfolio(symbol)
except ValueError as e:
    st.error(str(e))
    st.stop()
    
# Controllo portafoglio vuoto
if not portfolio:
    st.warning("Nessun ticker valido da elaborare.")
    st.stop()
# --------------------------------------------------
# Barra mesi
# --------------------------------------------------

months = [
    ("Gen", 1),
    ("Feb", 2),
    ("Mar", 3),
    ("Apr", 4),
    ("Mag", 5),
    ("Giu", 6),
    ("Lug", 7),
    ("Ago", 8),
    ("Set", 9),
    ("Ott", 10),
    ("Nov", 11),
    ("Dic", 12),
]

if "selected_month" not in st.session_state:
    st.session_state.selected_month = 12

st.markdown("### Mese")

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

st.caption(f"Mese selezionato: {selected_month_label}")


# --------------------------------------------------
# Download Yahoo
# --------------------------------------------------

if portfolio:
    with st.spinner("Download dati Yahoo Finance..."):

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
                    f"Ticker non trovato: {ticker}"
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
            axis=1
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
            f"Storico comune disponibile dal "
            f"{close.index[0]:%d/%m/%Y} → "
            f"{close.index[-1]:%d/%m/%Y}"
        )
        
    if close.empty:

        st.error("Ticker non trovato")

    else:
        results_df = build_ytd_dataframe(
            close,
            selected_month
        )
        
        monthly_df = build_monthly_dataframe(close)
        summary = build_monthly_summary(monthly_df)
        cumulative_df = build_cumulative_dataframe(close)
        highs_df = build_new_highs_by_month(close)
        if results_df.empty:

            st.warning(
                "Nessun dato disponibile"
            )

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
                title_name = (
                    f"Portafoglio ({len(portfolio)} strumenti)"
                )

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
            # -----------------------------------
            # Block Bootstrap Monte Carlo
            # -----------------------------------
            daily_returns = close.pct_change().dropna()

            st.markdown("### Block Bootstrap Monte Carlo")

            # -----------------------------------
            # Warning cumulativo
            # -----------------------------------

            if weekly_tickers:

                ticker_list = ", ".join(
                    f"{ticker} ({gap:.0f} giorni)"
                    for ticker, gap in weekly_tickers
                )

                st.warning(
                    "⚠️ Strumenti con quotazioni "
                    "prevalentemente settimanali: "
                    f"{ticker_list}. "
                    "Questi strumenti potrebbero alterare "
                    "le statistiche del Bootstrap giornaliero. "
                    "Valuta di escluderli oppure utilizzare "
                    "una simulazione settimanale."
                )
            render_help_montecarlo()

            n_simulations = st.number_input(
                "Numero simulazioni",
                min_value=100,
                max_value=20000,
                value=5000,
                step=500,
                help=HELP_SIMULATIONS,
            )

            block_size = st.number_input(
                "Dimensione blocchi (sedute)",
                min_value=1,
                max_value=252,
                value=20,
                step=1,
                help=HELP_BLOCK_SIZE,
            )

            n_days = st.number_input(
                "Orizzonte simulazione (sedute)",
                min_value=20,
                max_value=2520,
                value=252,
                step=20,
                help=HELP_HORIZON,
            )
            years_simulated = n_days / 252

            st.caption(
                f"Orizzonte simulato: {n_days} sedute "
                f"(circa {years_simulated:.2f} anni) | "
                f"Blocchi: {block_size} sedute | "
                f"Simulazioni: {n_simulations:,}"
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
                "Avvia simulazione",
                type="primary",
            ):

                try:

                    with st.spinner(
                        "Simulazione Monte Carlo in corso..."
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

                    st.success("Simulazione completata")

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