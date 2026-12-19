import pandas as pd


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