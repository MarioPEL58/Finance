import streamlit as st
import pandas as pd
import yfinance as yf
# import plotly.express as px

from services.parser import parse_portfolio
from services.yahoo import get_ticker_name
from services.seasonality import (
    build_ytd_dataframe,
    build_monthly_dataframe,
    color_monthly_table,
    build_monthly_summary,
    build_cumulative_dataframe,
    build_new_highs_by_month,
)
from components.monthly_summary import (
    render_monthly_summary
)
from components.ytd_chart import (render_ytd_chart)
from components.highs_chart import render_highs_chart
from components.kpi import render_kpi
# --------------------------------------------------
# Config
# --------------------------------------------------

st.set_page_config(
    page_title="Seasonality YTD",
    layout="wide",
)

st.title("📈 Seasonality YTD")

# --------------------------------------------------
# Input ticker
# --------------------------------------------------

symbol = st.text_input(
    "Ticker / Formula",
    value="MSFT",
    help="""
    Inserisci un ticker singolo o una formula di portafoglio.
    """
).strip().upper()

st.caption(
    "Esempio: MSFT | 60% CSSPX.MI + 20% EIMI.MI + 20% AGGH.MI"
)
try:
    portfolio = parse_portfolio(symbol)
except ValueError as e:
    st.error(str(e))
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
        
            close = close / close.iloc[0]
        
            weighted_series.append(
                close * weight
            )
        
        portfolio_df = pd.concat(
            weighted_series,
            axis=1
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
            # Tabella
            # -----------------------------------

            st.markdown("### Storico")

            table_df = (
                results_df[["Anno", "Performance"]]
                .sort_values("Anno")
                .set_index("Anno")
                .T
            )

            st.dataframe(
                table_df,
                width="stretch",
            )
            # -----------------------------------
            # grafico nuovi massimi
            # -----------------------------------
            render_highs_chart(highs_df)


            table_view = st.radio(
                "Vista heatmap",
                [
                    "Mensile",
                    "Cumulata",
                ],
                horizontal=True,
            )

            if table_view == "Mensile":

                selected_df = monthly_df

            else:

                selected_df = cumulative_df

            format_dict = {
                col: "{:.2f}%"
                for col in selected_df.columns
                if col != "Anno"
            }

            format_dict["Anno"] = "{:.0f}"

            data_columns = [
                col
                for col in selected_df.columns
                if col != "Anno"
            ]

            styled_df = (
                selected_df.style
                .format(format_dict)
                .map(
                    color_monthly_table,
                    subset=data_columns,
                )
            )

            st.dataframe(
                styled_df,
                width="stretch",
                hide_index=True,
                column_config={
                    "Anno": st.column_config.TextColumn(
                        "Anno",
                        width="small",
                    )
                }
            )
            if table_view == "Mensile":
                render_monthly_summary(
                    summary
                )
