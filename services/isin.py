import re

import streamlit as st
import yfinance as yf


# -----------------------------------
# Riconoscimento ISIN
# -----------------------------------

def is_isin(value):

    value = str(value).strip().upper()

    return bool(
        re.fullmatch(
            r"[A-Z]{2}[A-Z0-9]{9}[0-9]",
            value,
        )
    )


# -----------------------------------
# Ricerca ticker da ISIN
# -----------------------------------

@st.cache_data(ttl=86400)
def search_isin(isin):

    isin = isin.strip().upper()

    if not is_isin(isin):
        raise ValueError(
            f"ISIN non valido: {isin}"
        )

    try:

        results = yf.Search(
            isin,
            max_results=20,
            news_count=0,
            lists_count=0,
        ).quotes

    except Exception as e:

        raise ValueError(
            f"Ricerca Yahoo non riuscita: {e}"
        ) from e

    candidates = []

    for item in results:

        ticker = item.get("symbol")

        if not ticker:
            continue

        candidates.append({
            "ticker": ticker,
            "name": (
                item.get("longname")
                or item.get("shortname")
                or ticker
            ),
            "exchange": item.get("exchange", ""),
        })

    # Preferenza Borsa Italiana
    candidates.sort(
        key=lambda x: (
            not x["ticker"].endswith(".MI"),
            x["ticker"],
        )
    )

    return candidates