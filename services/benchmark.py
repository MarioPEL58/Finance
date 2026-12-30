import pandas as pd
import yfinance as yf
import numpy as np

from services.currency import convert_currency

from services.market_data import detect_price_frequency

# --------------------------------------------------
# Download benchmark
# --------------------------------------------------

def download_benchmark(
    ticker: str,
    base_currency: str,
) -> pd.Series:

    ticker = ticker.strip().upper()

    if not ticker:
        raise ValueError(
            "Inserire un ticker benchmark valido."
        )

    data = yf.download(
        ticker,
        period="max",
        auto_adjust=True,
        progress=False,
    )

    if data.empty:
        raise ValueError(
            f"Benchmark non trovato: {ticker}"
        )

    close = data["Close"]

    if isinstance(close, pd.DataFrame):
        close = close.iloc[:, 0]

    close = close.dropna().sort_index()

    if close.empty:
        raise ValueError(
            f"Nessun prezzo disponibile per {ticker}"
        )

    # Conversione nella valuta del portafoglio
    close = convert_currency(
        close,
        ticker,
        base_currency,
    )

    return close.dropna().sort_index()


# --------------------------------------------------
# Allineamento serie storiche
# --------------------------------------------------

def align_benchmark_series(
    portfolio_close: pd.Series,
    benchmark_close: pd.Series,
) -> pd.DataFrame:

    if (
        portfolio_close is None
        or portfolio_close.empty
        or benchmark_close is None
        or benchmark_close.empty
    ):
        return pd.DataFrame()

    portfolio = portfolio_close.dropna().sort_index()
    benchmark = benchmark_close.dropna().sort_index()

    # Allineamento sulle date comuni
    aligned = pd.concat(
        [
            portfolio.rename("Portfolio"),
            benchmark.rename("Benchmark"),
        ],
        axis=1,
        join="inner",
        sort=True,
    ).dropna()

    if len(aligned) < 2:
        return pd.DataFrame()

    # Controllo valori positivi
    if (aligned <= 0).any().any():
        raise ValueError(
            "Le serie contengono prezzi non validi."
        )

    return aligned


# --------------------------------------------------
# Normalizzazione a 100
# --------------------------------------------------

def normalize_benchmark_series(
    aligned_df: pd.DataFrame,
) -> pd.DataFrame:

    if aligned_df is None or aligned_df.empty:
        return pd.DataFrame()

    normalized = (
        aligned_df / aligned_df.iloc[0]
    ) * 100

    return normalized


# --------------------------------------------------
# Statistiche comparative
# --------------------------------------------------

def calculate_benchmark_statistics(
    normalized_df: pd.DataFrame,
) -> dict:

    if (
        normalized_df is None
        or normalized_df.empty
        or len(normalized_df) < 2
    ):
        return {}

    start_date = normalized_df.index[0]
    end_date = normalized_df.index[-1]

    years = (
        end_date - start_date
    ).days / 365.25

    if years <= 0:
        return {}

    results = {}

    for column in ["Portfolio", "Benchmark"]:

        start_value = normalized_df[column].iloc[0]
        end_value = normalized_df[column].iloc[-1]

        cumulative_return = (
            end_value / start_value - 1
        ) * 100

        cagr = (
            (end_value / start_value) ** (1 / years)
            - 1
        ) * 100

        results[column] = {
            "cumulative_return": cumulative_return,
            "cagr": cagr,
        }

    results["period"] = {
        "start": start_date,
        "end": end_date,
        "years": years,
        "observations": len(normalized_df),
    }

    results["outperformance"] = (
        results["Portfolio"]["cumulative_return"]
        - results["Benchmark"]["cumulative_return"]
    )

    return results
# --------------------------------------------------
# Statistiche di rischio benchmark
# --------------------------------------------------

def calculate_benchmark_risk(
    normalized_df: pd.DataFrame,
) -> dict:

    if (
        normalized_df is None
        or normalized_df.empty
        or len(normalized_df) < 3
    ):
        return {}

    required = ["Portfolio", "Benchmark"]

    if not all(
        col in normalized_df.columns
        for col in required
    ):
        return {}

    prices = normalized_df[required].dropna()

    if len(prices) < 3:
        return {}

    if (prices <= 0).any().any():
        return {}

    # Rendimenti tra osservazioni consecutive
    returns = prices.pct_change().dropna()

    # Maximum Drawdown sull'intero periodo comune
    running_max = prices.cummax()

    drawdown = (
        prices / running_max - 1
    ) * 100

    portfolio_mdd = drawdown["Portfolio"].min()
    benchmark_mdd = drawdown["Benchmark"].min()

    # Evita il calcolo della correlazione
    # quando una delle serie è costante

    if (
        returns["Portfolio"].nunique() <= 1
        or returns["Benchmark"].nunique() <= 1
    ):
        correlation = float("nan")
    else:
        correlation = returns["Portfolio"].corr(
            returns["Benchmark"]
        )

    return {
        "Portfolio": {
            "max_drawdown": portfolio_mdd,
        },
        "Benchmark": {
            "max_drawdown": benchmark_mdd,
        },
        "correlation": correlation,
    }

# --------------------------------------------------
# Volatilità annualizzata benchmark
# --------------------------------------------------

def calculate_benchmark_volatility(
    normalized_df: pd.DataFrame,
) -> dict:

    if normalized_df is None or normalized_df.empty:
        return {}

    required = ["Portfolio", "Benchmark"]

    if not all(
        col in normalized_df.columns
        for col in required
    ):
        return {}

    prices = (
        normalized_df[required]
        .dropna()
        .sort_index()
    )

    if (
        len(prices) < 20
        or not isinstance(prices.index, pd.DatetimeIndex)
        or prices.index.has_duplicates
    ):
        return {}

    if (
        not np.isfinite(prices.to_numpy(dtype=float)).all()
        or (prices <= 0).any().any()
    ):
        return {}

    # -----------------------------------
    # Verifica frequenza
    # -----------------------------------

    frequency_info = detect_price_frequency(
        prices["Portfolio"]
    )

    if frequency_info["frequency"] != "Giornaliera":
        return {}

    # -----------------------------------
    # Verifica lacune temporali
    # -----------------------------------

    gaps = (
        prices.index.to_series()
        .diff()
        .dt.days
        .dropna()
    )

    # Non annualizzare come giornalieri
    # dati con interruzioni superiori a 10 giorni
    if gaps.empty or gaps.max() > 10:
        return {}

    # -----------------------------------
    # Rendimenti giornalieri
    # -----------------------------------

    daily_returns = prices.pct_change(
        fill_method=None
    ).dropna()

    if len(daily_returns) < 19:
        return {}

    # -----------------------------------
    # Volatilità annualizzata
    # -----------------------------------

    annual_factor = np.sqrt(252)

    portfolio_volatility = (
        daily_returns["Portfolio"].std(ddof=1)
        * annual_factor
        * 100
    )

    benchmark_volatility = (
        daily_returns["Benchmark"].std(ddof=1)
        * annual_factor
        * 100
    )

    return {
        "Portfolio": {
            "volatility": float(portfolio_volatility),
        },
        "Benchmark": {
            "volatility": float(benchmark_volatility),
        },
        "frequency": "daily",
        "observations": len(daily_returns),
    }