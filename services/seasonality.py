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

def build_monthly_dataframe(
    close: pd.Series,
) -> pd.DataFrame:

    rows = []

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

        row = {
            "Anno": year
        }

        annual_start = close_year.iloc[0]
        annual_end = close_year.iloc[-1]

        row["Totale"] = round(
            (
                annual_end
                / annual_start
                - 1
            ) * 100,
            2,
        )

        for month in range(1, 13):

            month_data = close_year[
                close_year.index.month == month
            ]

            if len(month_data) < 2:

                row[month] = None
                continue

            start_price = month_data.iloc[0]
            end_price = month_data.iloc[-1]

            row[month] = round(
                (
                    end_price
                    / start_price
                    - 1
                ) * 100,
                2,
            )

        rows.append(row)

    monthly_df = pd.DataFrame(rows)

    if monthly_df.empty:
        return pd.DataFrame(
            columns=[
                "Anno",
                "Gen", "Feb", "Mar", "Apr",
                "Mag", "Giu", "Lug", "Ago",
                "Set", "Ott", "Nov", "Dic",
                "Totale",
            ]
        )
    month_names = {
        1: "Gen",
        2: "Feb",
        3: "Mar",
        4: "Apr",
        5: "Mag",
        6: "Giu",
        7: "Lug",
        8: "Ago",
        9: "Set",
        10: "Ott",
        11: "Nov",
        12: "Dic",
    }
    
    monthly_df = monthly_df.rename(
        columns=month_names
    )
    
    monthly_df = monthly_df[
        [
            "Anno",
            "Gen",
            "Feb",
            "Mar",
            "Apr",
            "Mag",
            "Giu",
            "Lug",
            "Ago",
            "Set",
            "Ott",
            "Nov",
            "Dic",
            "Totale",
        ]
    ]
    
    # monthly_df = monthly_df.set_index("Anno")
    
    return monthly_df

def build_cumulative_dataframe(
    close: pd.Series,
) -> pd.DataFrame:

    rows = []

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

        year_start = close_year.iloc[0]

        row = {
            "Anno": year
        }

        for month in range(1, 13):

            month_data = close_year[
                close_year.index.month <= month
            ]

            if len(month_data) < 2:

                row[month] = None
                continue

            end_price = month_data.iloc[-1]

            perf = (
                end_price / year_start - 1
            ) * 100

            row[month] = round(
                float(perf),
                2,
            )

        # totale anno

        year_end = close_year.iloc[-1]

        row["Totale"] = round(
            (
                year_end / year_start - 1
            ) * 100,
            2,
        )

        rows.append(row)

    cumulative_df = pd.DataFrame(rows)

    if cumulative_df.empty:
        return pd.DataFrame(
            columns=[
                "Anno",
                "Gen", "Feb", "Mar", "Apr",
                "Mag", "Giu", "Lug", "Ago",
                "Set", "Ott", "Nov", "Dic",
                "Totale",
            ]
        )
    month_names = {
        1: "Gen",
        2: "Feb",
        3: "Mar",
        4: "Apr",
        5: "Mag",
        6: "Giu",
        7: "Lug",
        8: "Ago",
        9: "Set",
        10: "Ott",
        11: "Nov",
        12: "Dic",
    }

    cumulative_df = cumulative_df.rename(
        columns=month_names
    )

    columns_order = [
        "Anno",
        "Gen", "Feb", "Mar", "Apr",
        "Mag", "Giu", "Lug", "Ago",
        "Set", "Ott", "Nov", "Dic",
        "Totale",
    ]

    cumulative_df = cumulative_df[
        columns_order
    ]

    return cumulative_df

def color_monthly_table(value):

    if pd.isna(value):
        return ""

    if value > 0:
        return (
            "background-color: #0f5132;"
            "color: white;"
        )

    if value < 0:
        return (
            "background-color: #842029;"
            "color: white;"
        )

    return ""
    
def build_monthly_summary(
    monthly_df
):

    summary = {}

    month_columns = [
        col
        for col in monthly_df.columns
        if col != "Anno"
    ]

    for month in month_columns:

        positive = (
            monthly_df[month] > 0
        ).sum()

        negative = (
            monthly_df[month] < 0
        ).sum()

        summary[month] = (
            positive,
            negative,
        )

    return summary
import pandas as pd


def build_new_highs_by_month(
    close: pd.Series,
) -> pd.DataFrame:

    counts = {
        month: 0
        for month in range(1, 13)
    }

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

        year_data = close[
            close.index.year == year
        ]

        if len(year_data) < 2:
            continue

        max_date = (
            year_data.idxmax()
        )

        counts[
            max_date.month
        ] += 1

    month_names = {
        1: "Gen",
        2: "Feb",
        3: "Mar",
        4: "Apr",
        5: "Mag",
        6: "Giu",
        7: "Lug",
        8: "Ago",
        9: "Set",
        10: "Ott",
        11: "Nov",
        12: "Dic",
    }

    return pd.DataFrame(
        {
            "Mese": [
                month_names[m]
                for m in range(1, 13)
            ],
            "NuoviMassimi": [
                counts[m]
                for m in range(1, 13)
            ],
        }
    )