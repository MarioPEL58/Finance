import pandas as pd
import numpy as np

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
# --------------------------------------------------
# Drawdown storico
# --------------------------------------------------

def build_drawdown_dataframe(close: pd.Series) -> pd.DataFrame:

    if close is None or close.empty:
        return pd.DataFrame()

    prices = close.dropna().sort_index()

    if len(prices) < 2:
        return pd.DataFrame()

    # Massimo progressivo dello storico
    running_max = prices.cummax()

    # Drawdown percentuale
    drawdown = (
        prices / running_max - 1
    ) * 100

    return pd.DataFrame({
        "Drawdown": drawdown
    })
def build_drawdown_statistics(close, drawdown_df):

    if (
        close is None
        or close.empty
        or drawdown_df is None
        or drawdown_df.empty
    ):
        return None

    prices = close.dropna().sort_index()

    if len(prices) < 2:
        return None

    dd = drawdown_df["Drawdown"]

    # -----------------------------------
    # Drawdown storico e corrente
    # -----------------------------------

    max_drawdown = dd.min()
    current_drawdown = dd.iloc[-1]
    max_drawdown_date = dd.idxmin()
    current_drawdown_date = dd.index[-1]

    # -----------------------------------
    # Peggior drawdown ultimi 12 mesi
    # -----------------------------------

    last_date = dd.index[-1]

    start_12m = last_date - pd.DateOffset(months=12)

    dd_12m = dd.loc[dd.index >= start_12m]

    max_drawdown_12m = dd_12m.min()
    max_drawdown_12m_date = dd_12m.idxmin()

    # -----------------------------------
    # Durata e recupero
    # -----------------------------------

    running_max = prices.cummax()

    max_recovery_days = 0
    last_recovery_days = None
    current_duration = 0

    # Posizione dell'ultimo massimo raggiunto
    peak_position = 0

    # Indica se siamo in un drawdown
    in_drawdown = False

    for i in range(1, len(prices)):

        if prices.iloc[i] >= running_max.iloc[i]:

            if in_drawdown:

                recovery_days = i - peak_position
                last_recovery_days = recovery_days

                max_recovery_days = max(
                    max_recovery_days,
                    recovery_days,
                )

                in_drawdown = False

            peak_position = i

        else:

            in_drawdown = True

    # Drawdown ancora aperto
    if in_drawdown:
        current_duration = (
            len(prices) - 1 - peak_position
        )

    return {
        "max_drawdown": float(max_drawdown),
        "current_drawdown": float(current_drawdown),
        "max_drawdown_12m": float(max_drawdown_12m),
        "max_recovery_days": max_recovery_days,
        "last_recovery_days": last_recovery_days,
        "current_duration": current_duration,
        "max_drawdown_date": max_drawdown_date,
        "max_drawdown_12m_date": max_drawdown_12m_date,
        "current_drawdown_date": current_drawdown_date,
    }
# --------------------------------------------------
# Rolling Returns - Calendar Based
# --------------------------------------------------

def build_rolling_returns(
    close: pd.Series,
    years: int = 3,
    annualized: bool = True,
    tolerance_days: int = 10,
) -> pd.Series:

    # -----------------------------------
    # Validazione parametri
    # -----------------------------------

    if isinstance(years, bool) or not isinstance(years, int):
        raise ValueError("years deve essere un numero intero.")

    if not 1 <= years <= 20:
        raise ValueError("years deve essere compreso tra 1 e 20.")

    if not isinstance(annualized, bool):
        raise ValueError("annualized deve essere True o False.")

    if (
        isinstance(tolerance_days, bool)
        or not isinstance(tolerance_days, int)
        or tolerance_days < 0
    ):
        raise ValueError(
            "tolerance_days deve essere un intero non negativo."
        )

    # -----------------------------------
    # Preparazione prezzi
    # -----------------------------------

    if close is None or close.empty:
        return pd.Series(
            dtype=float,
            name="RollingReturn",
        )

    prices = pd.to_numeric(
        close,
        errors="coerce",
    ).dropna().sort_index()

    if prices.empty:
        return pd.Series(
            dtype=float,
            name="RollingReturn",
        )

    if not isinstance(prices.index, pd.DatetimeIndex):
        raise ValueError(
            "La serie deve avere un DatetimeIndex."
        )

    if prices.index.has_duplicates:
        raise ValueError(
            "La serie contiene date duplicate."
        )

    if not np.isfinite(prices.to_numpy()).all():
        raise ValueError(
            "La serie contiene prezzi non finiti."
        )

    if (prices <= 0).any():
        raise ValueError(
            "I prezzi devono essere maggiori di zero."
        )

    # -----------------------------------
    # Calcolo finestre temporali
    # -----------------------------------

    records = []

    for end_date, end_price in prices.items():

        # Data iniziale teorica
        target_date = end_date - pd.DateOffset(
            years=years
        )

        # Cerca l'ultima quotazione disponibile
        # precedente o coincidente con target_date
        start_position = prices.index.searchsorted(
            target_date,
            side="right",
        ) - 1

        if start_position < 0:
            continue

        start_date = prices.index[start_position]

        # Scostamento dalla data teorica
        gap_days = (
            target_date - start_date
        ).days

        if gap_days > tolerance_days:
            continue

        start_price = prices.iloc[start_position]

        # -----------------------------------
        # Rendimento cumulato
        # -----------------------------------

        cumulative_return = (
            end_price / start_price - 1
        )

        # -----------------------------------
        # Annualizzazione
        # -----------------------------------

        if annualized:

            actual_years = (
                end_date - start_date
            ).total_seconds() / (365.25 * 86400)

            if actual_years <= 0:
                continue

            rolling_return = (
                (end_price / start_price)
                ** (1 / actual_years)
                - 1
            )

        else:

            rolling_return = cumulative_return

        records.append(
            (
                end_date,
                rolling_return * 100,
            )
        )

    # -----------------------------------
    # Costruzione serie finale
    # -----------------------------------

    if not records:
        return pd.Series(
            dtype=float,
            name="RollingReturn",
        )

    result = pd.Series(
        data=[value for _, value in records],
        index=pd.DatetimeIndex(
            [date for date, _ in records]
        ),
        name="RollingReturn",
        dtype=float,
    )

    return result