import yfinance as yf


def get_ticker_name(ticker: str) -> str:

    try:

        info = yf.Ticker(ticker).info

        return (
            info.get("longName")
            or info.get("shortName")
            or info.get("name")
            or ticker
        )

    except Exception:

        return ticker