import pandas as pd
import yfinance as yf
import streamlit as st


@st.cache_data(ttl=86400)
def get_ticker_currency(ticker: str) -> str:

    ticker = ticker.strip().upper()

    currency = None

    try:
        currency = yf.Ticker(ticker).fast_info.get(
            "currency"
        )
    except Exception:
        pass

    if not currency:

        try:
            currency = yf.Ticker(ticker).info.get(
                "currency"
            )
        except Exception:
            pass

    if not currency:
        raise ValueError(
            f"Valuta non disponibile per {ticker}"
        )

    return currency.upper()
@st.cache_data(ttl=86400)
def get_ticker_currency(ticker: str) -> str:

    ticker = ticker.strip().upper()

    currency = None

    try:
        currency = yf.Ticker(ticker).fast_info.get(
            "currency"
        )
    except Exception:
        pass

    if not currency:

        try:
            currency = yf.Ticker(ticker).info.get(
                "currency"
            )
        except Exception:
            pass

    if not currency:
        raise ValueError(
            f"Valuta non disponibile per {ticker}"
        )

    return currency.upper()
@st.cache_data(ttl=3600)
def get_exchange_rate(currency):

    if currency == "EUR":
        return None

    pair = f"EUR{currency}=X"

    data = yf.download(
        pair,
        period="max",
        auto_adjust=True,
        progress=False,
    )

    if data.empty:
        raise ValueError(
            f"Cambio non disponibile: {pair}"
        )

    fx = data["Close"]

    if isinstance(fx, pd.DataFrame):
        fx = fx.iloc[:, 0]

    fx = pd.to_numeric(
        fx,
        errors="coerce",
    ).dropna()

    if fx.empty or (fx <= 0).any():
        raise ValueError(
            f"Cambio non valido: {pair}"
        )

    return fx


def convert_currency(
    close,
    ticker,
    base_currency="EUR",
):

    currency = get_ticker_currency(ticker)

    base_currency = base_currency.upper()

    # Nessuna conversione necessaria
    if currency == base_currency:
        return close

    # Cambio: valuta destinazione / valuta origine
    # Esempio EURUSD=X: quanti USD per 1 EUR
    pair = f"{base_currency}{currency}=X"

    fx = get_exchange_rate_pair(pair)

    fx_aligned = fx.reindex(
        close.index,
        method="ffill",
    )

    valid = (
        fx_aligned.notna()
        & (fx_aligned > 0)
    )

    converted = (
        close.loc[valid]
        / fx_aligned.loc[valid]
    )

    if converted.empty:
        raise ValueError(
            f"Conversione {currency} -> "
            f"{base_currency} impossibile per {ticker}"
        )

    return converted
@st.cache_data(ttl=3600)
def get_exchange_rate_pair(pair):

    data = yf.download(
        pair,
        period="max",
        auto_adjust=True,
        progress=False,
    )

    if data.empty:
        raise ValueError(
            f"Cambio non disponibile: {pair}"
        )

    fx = data["Close"]

    if isinstance(fx, pd.DataFrame):
        fx = fx.iloc[:, 0]

    fx = pd.to_numeric(
        fx,
        errors="coerce",
    ).dropna()

    fx = fx[fx > 0]

    if fx.empty:
        raise ValueError(
            f"Cambio non valido: {pair}"
        )

    return fx.sort_index()