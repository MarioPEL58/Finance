import pandas as pd

def build_ytd_dataframe(
    close: pd.Series,
    selected_month: int,
):
    results = []

    years = sorted(
        close.index.year.unique()
    )

    first_year = close.index[0].year
    first_month = close.index[0].month

    for year in years:

        if (
            year == first_year
            and first_month > 1
        ):
            continue

        close_year = close[
            close.index.year == year
        ]

        if len(close_year) < 2:
            continue

        start_price = close_year.iloc[0]

        close_month = close_year[
            close_year.index.month <= selected_month
        ]

        if close_month.empty:
            continue

        end_price = close_month.iloc[-1]

        performance = (
            end_price / start_price - 1
        ) * 100

        results.append(
            {
                "Anno": year,
                "Performance": round(
                    float(performance),
                    2
                )
            }
        )

    return pd.DataFrame(results)
