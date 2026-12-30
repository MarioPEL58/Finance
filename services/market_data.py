import pandas as pd
import yfinance as yf

from services.currency import convert_currency


def detect_price_frequency(
    prices: pd.Series,
) -> dict:

    prices = prices.dropna().sort_index()

    if len(prices) < 10:
        return {
            "frequency": "Insufficiente",
            "median_gap": None,
            "observations": len(prices),
        }

    gaps = (
        prices.index.to_series()
        .diff()
        .dt.days
        .dropna()
    )

    median_gap = float(
        gaps.median()
    )

    if median_gap <= 3:
        frequency = "Giornaliera"

    elif 5 <= median_gap <= 10:
        frequency = "Settimanale"

    else:
        frequency = "Irregolare"

    return {
        "frequency": frequency,
        "median_gap": median_gap,
        "observations": len(prices),
    }
# --------------------------------------------------
# Download e costruzione portafoglio
# --------------------------------------------------

def load_portfolio_prices(
    portfolio,
    base_currency,
):

    weighted_series = []
    weekly_tickers = []

    for ticker, weight in portfolio:

        # -----------------------------------
        # Download Yahoo Finance
        # -----------------------------------

        close = yf.download(
            ticker,
            period="max",
            auto_adjust=True,
            progress=False,
        )["Close"]

        if isinstance(close, pd.DataFrame):
            close = close.iloc[:, 0]

        if close.empty:
            raise ValueError(
                f"Ticker non trovato: {ticker}"
            )

        # -----------------------------------
        # Conversione valutaria
        # -----------------------------------

        close = convert_currency(
            close,
            ticker,
            base_currency,
        )

        # -----------------------------------
        # Controllo frequenza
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

        # -----------------------------------
        # Normalizzazione
        # -----------------------------------

        close = close / close.iloc[0]

        weighted_series.append(
            close * weight
        )

    # -----------------------------------
    # Costruzione portafoglio
    # -----------------------------------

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

    return close, weekly_tickers