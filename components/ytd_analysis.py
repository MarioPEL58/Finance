import streamlit as st

from utils.i18n import t

from services.seasonality import build_ytd_dataframe
from services.yahoo import get_ticker_name

from components.partial_performance import render_partial_performance
from components.kpi import render_kpi
from components.ytd_chart import render_ytd_chart
from components.render_table import render_historical_table

# --------------------------------------------------
# Selettore mesi YTD
# --------------------------------------------------

def render_month_selector():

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

    # -----------------------------------
    # Stato iniziale
    # -----------------------------------

    if "selected_month" not in st.session_state:
        st.session_state.selected_month = 12

    selected_month = st.session_state.selected_month

    # -----------------------------------
    # Titolo
    # -----------------------------------

    st.markdown(
        f"### {t('month')}"
    )

    # -----------------------------------
    # Pulsanti mesi
    # -----------------------------------

    cols = st.columns(12)

    for col, (label, month_num) in zip(
        cols,
        months,
    ):

        with col:

            if st.button(
                label,
                key=f"month_{month_num}",
                use_container_width=True,
                type=(
                    "primary"
                    if month_num == selected_month
                    else "secondary"
                ),
            ):

                st.session_state.selected_month = (
                    month_num
                )

                st.rerun()

    # -----------------------------------
    # Mese selezionato
    # -----------------------------------

    selected_month = (
        st.session_state.selected_month
    )

    selected_month_label = next(
        label
        for label, month_num in months
        if month_num == selected_month
    )

    # -----------------------------------
    # Caption
    # -----------------------------------

    st.caption(
        t(
            "selected_month",
            month=selected_month_label,
        )
    )

    return (
        selected_month,
        selected_month_label,
    )

# --------------------------------------------------
# Contenuto analisi YTD
# --------------------------------------------------

def render_ytd_content(
    close,
    portfolio,
    symbol,
):

    if close is None or close.empty:
        return

    # -----------------------------------
    # Selettore mesi
    # -----------------------------------

    selected_month, selected_month_label = (
        render_month_selector()
    )

    # -----------------------------------
    # Calcolo YTD
    # -----------------------------------

    results_df = build_ytd_dataframe(
        close,
        selected_month,
    )

    # -----------------------------------
    # Storico insufficiente
    # -----------------------------------

    if results_df.empty:

        st.warning(
            t(
                "insufficient_history",
                start=f"{close.index[0]:%d/%m/%Y}",
            )
        )

        render_partial_performance(close)

        return

    # -----------------------------------
    # KPI
    # -----------------------------------

    avg_perf = render_kpi(
        results_df,
        close,
    )

    # -----------------------------------
    # Colori
    # -----------------------------------

    results_df["Colore"] = (
        results_df["Performance"].apply(
            lambda x: "green" if x >= 0 else "red"
        )
    )

    # -----------------------------------
    # Titolo grafico
    # -----------------------------------

    if len(portfolio) == 1:

        ticker = portfolio[0][0]

        title_name = (
            f"{ticker} - "
            f"{get_ticker_name(ticker)}"
        )

    elif len(portfolio) <= 3:

        title_name = symbol

    else:

        title_name = t(
            "portfolio_name",
            count=len(portfolio),
        )

    # -----------------------------------
    # Grafico YTD
    # -----------------------------------

    render_ytd_chart(
        results_df,
        title_name,
        selected_month_label,
        avg_perf,
    )

    # -----------------------------------
    # Tabella storica
    # -----------------------------------

    render_historical_table(
        results_df
    )


# --------------------------------------------------
# Expander YTD per modalità Report
# --------------------------------------------------

def render_ytd_analysis(
    close,
    portfolio,
    symbol,
):

    if close is None or close.empty:
        return

    with st.expander(
        t("ytd_analysis_title"),
        expanded=False,
        key="exp_ytd",
        on_change="rerun",
    ):

        render_ytd_content(
            close=close,
            portfolio=portfolio,
            symbol=symbol,
        )