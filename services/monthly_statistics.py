import pandas as pd


MONTH_COLUMNS = [
    "Gen", "Feb", "Mar", "Apr",
    "Mag", "Giu", "Lug", "Ago",
    "Set", "Ott", "Nov", "Dic",
]


def build_monthly_statistics(monthly_df):

    if monthly_df is None or monthly_df.empty:
        return pd.DataFrame()

    records = []

    for month in MONTH_COLUMNS:

        if month not in monthly_df.columns:
            continue

        returns = pd.to_numeric(
            monthly_df[month],
            errors="coerce",
        ).dropna()

        if returns.empty:
            continue

        records.append({
            "Mese": month,
            "Media": returns.mean(),
            "Mediana": returns.median(),
            "Positivi": (returns > 0).mean() * 100,
            "Osservazioni": len(returns),
        })

    return pd.DataFrame(records)