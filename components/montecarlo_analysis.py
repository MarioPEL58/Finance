import streamlit as st

from services.bootstrap import simulate_block_bootstrap

from components.bootstrap_chart import (
    render_bootstrap_chart,
    render_bootstrap_paths,
)

from components.help_montecarlo import render_help_montecarlo

from utils.i18n import t


# --------------------------------------------------
# Analisi Block Bootstrap Monte Carlo
# --------------------------------------------------

def render_montecarlo_content(
    close,
    symbol,
    base_currency,
    weekly_tickers,
):

    if close is None or close.empty:
        return

    # -----------------------------------
    # Warning frequenza settimanale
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

    # -----------------------------------
    # Help metodologico
    # -----------------------------------

    render_help_montecarlo()

    # -----------------------------------
    # Parametri simulazione
    # -----------------------------------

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
    # Firma dati e parametri
    # -----------------------------------

    bootstrap_signature = (
        symbol,
        base_currency,
        close.index[0],
        close.index[-1],
        len(close),
        int(n_simulations),
        int(block_size),
        int(n_days),
    )

    bootstrap_result = st.session_state.get(
        "bootstrap_result"
    )

    # Invalida risultati non più coerenti
    if (
        bootstrap_result is not None
        and bootstrap_result["signature"] != bootstrap_signature
    ):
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

            st.session_state["bootstrap_result"] = {
                "signature": bootstrap_signature,
                "paths_df": paths_df,
                "final_returns": final_returns,
                "n_days": int(n_days),
            }

            st.success(
                t("simulation_completed")
            )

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
        
# --------------------------------------------------
# Expander Monte Carlo per modalità Report
# --------------------------------------------------

def render_montecarlo_analysis(
    close,
    symbol,
    base_currency,
    weekly_tickers,
):

    if close is None or close.empty:
        return

    with st.expander(
        f"🎲 {t('bootstrap_title')}",
        expanded=False,
        key="exp_montecarlo",
        on_change="rerun",
    ):

        render_montecarlo_content(
            close=close,
            symbol=symbol,
            base_currency=base_currency,
            weekly_tickers=weekly_tickers,
        )