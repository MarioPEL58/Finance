import numpy as np
import pandas as pd
import pytest

from services.seasonality import build_rolling_returns


# ==================================================
# FIXTURE - Serie giornaliera sintetica
# ==================================================

@pytest.fixture
def sample_prices():

    dates = pd.bdate_range(
        start="2020-01-01",
        end="2025-12-31",
    )

    # Crescita composta del 10% per anno di calendario
    elapsed_years = (
        (dates - dates[0]).days / 365.25
    )

    prices = 100 * (1.10 ** elapsed_years)

    return pd.Series(
        prices,
        index=dates,
        dtype=float,
    )


# ==================================================
# TEST 1 - Rolling Return 1 anno
# ==================================================

def test_rolling_one_year(sample_prices):

    result = build_rolling_returns(
        sample_prices,
        years=1,
        annualized=False,
    )

    assert not result.empty

    end_date = result.index[-1]

    target_date = end_date - pd.DateOffset(years=1)

    start_date = sample_prices.index[
        sample_prices.index <= target_date
    ][-1]

    expected = (
        sample_prices.loc[end_date]
        / sample_prices.loc[start_date]
        - 1
    ) * 100

    assert result.iloc[-1] == pytest.approx(expected)


# ==================================================
# TEST 2 - Rendimento cumulato 3 anni
# ==================================================

def test_rolling_three_years_cumulative(sample_prices):

    result = build_rolling_returns(
        sample_prices,
        years=3,
        annualized=False,
    )

    assert not result.empty

    end_date = result.index[-1]

    target_date = end_date - pd.DateOffset(years=3)

    start_date = sample_prices.index[
        sample_prices.index <= target_date
    ][-1]

    expected = (
        sample_prices.loc[end_date]
        / sample_prices.loc[start_date]
        - 1
    ) * 100

    assert result.iloc[-1] == pytest.approx(expected)


# ==================================================
# TEST 3 - Rendimento annualizzato 3 anni
# ==================================================

def test_rolling_three_years_annualized(sample_prices):

    result = build_rolling_returns(
        sample_prices,
        years=3,
        annualized=True,
    )

    assert not result.empty

    assert result.iloc[-1] == pytest.approx(
        10.0,
        abs=1e-8,
    )


# ==================================================
# TEST 4 - Numero finestre
# ==================================================

def test_rolling_window_count(sample_prices):

    result = build_rolling_returns(
        sample_prices,
        years=1,
    )

    assert not result.empty

    assert len(result) <= len(sample_prices)

    assert result.index.is_monotonic_increasing
    assert result.index.is_unique


# ==================================================
# TEST 5 - Date dei risultati
# ==================================================

def test_rolling_dates(sample_prices):

    result = build_rolling_returns(
        sample_prices,
        years=1,
    )

    assert not result.empty

    assert result.index[0] >= (
        sample_prices.index[0]
        + pd.DateOffset(years=1)
    )

    assert result.index[-1] == sample_prices.index[-1]


# ==================================================
# TEST 6 - Storico insufficiente
# ==================================================

def test_insufficient_history():

    dates = pd.bdate_range(
        start="2025-01-01",
        periods=100,
    )

    prices = pd.Series(
        np.linspace(100, 120, 100),
        index=dates,
    )

    result = build_rolling_returns(
        prices,
        years=1,
    )

    assert result.empty


# ==================================================
# TEST 7 - Serie vuota
# ==================================================

def test_empty_series():

    prices = pd.Series(dtype=float)

    result = build_rolling_returns(prices)

    assert result.empty


# ==================================================
# TEST 8 - Prezzi non validi
# ==================================================

def test_invalid_prices():

    dates = pd.bdate_range(
        start="2025-01-01",
        periods=300,
    )

    prices = pd.Series(
        np.ones(300) * 100,
        index=dates,
    )

    prices.iloc[10] = 0

    with pytest.raises(ValueError):
        build_rolling_returns(
            prices,
            years=1,
        )


# ==================================================
# TEST 9 - Orizzonti non validi
# ==================================================

@pytest.mark.parametrize(
    "years",
    [0, 21, -1, 2.5, True],
)
def test_invalid_years(years):

    prices = pd.Series(
        [100, 110, 120],
        index=pd.date_range(
            "2025-01-01",
            periods=3,
        ),
    )

    with pytest.raises(ValueError):
        build_rolling_returns(
            prices,
            years=years,
        )


# ==================================================
# TEST 10 - Modalità non valida
# ==================================================

def test_invalid_annualized():

    prices = pd.Series(
        [100, 110, 120],
        index=pd.date_range(
            "2025-01-01",
            periods=3,
        ),
    )

    with pytest.raises(ValueError):
        build_rolling_returns(
            prices,
            years=1,
            annualized="yes",
        )


# ==================================================
# TEST 11 - Rendimento negativo
# ==================================================

def test_negative_return():

    dates = pd.bdate_range(
        start="2024-01-01",
        end="2025-12-31",
    )

    elapsed_years = (
        (dates - dates[0]).days / 365.25
    )

    prices = pd.Series(
        100 * (0.80 ** elapsed_years),
        index=dates,
    )

    result = build_rolling_returns(
        prices,
        years=1,
        annualized=False,
    )

    assert not result.empty
    assert result.iloc[-1] < 0


# ==================================================
# TEST 12 - Prezzi originali invariati
# ==================================================

def test_original_prices_unchanged(sample_prices):

    original = sample_prices.copy(deep=True)

    build_rolling_returns(
        sample_prices,
        years=3,
    )

    pd.testing.assert_series_equal(
        sample_prices,
        original,
    )


# ==================================================
# TEST 13 - Serie settimanale
# ==================================================

def test_weekly_prices():

    dates = pd.date_range(
        start="2020-01-03",
        end="2025-12-26",
        freq="W-FRI",
    )

    elapsed_years = (
        (dates - dates[0]).days / 365.25
    )

    prices = pd.Series(
        100 * (1.08 ** elapsed_years),
        index=dates,
    )

    result = build_rolling_returns(
        prices,
        years=3,
        annualized=True,
    )

    assert not result.empty

    assert result.iloc[-1] == pytest.approx(
        8.0,
        abs=1e-8,
    )


# ==================================================
# TEST 14 - Tolleranza 10 giorni
# ==================================================

def test_tolerance_10_days():

    dates = pd.to_datetime([
        "2023-01-01",
        "2023-01-05",
        "2024-01-10",
    ])

    prices = pd.Series(
        [100, 105, 120],
        index=dates,
    )

    result = build_rolling_returns(
        prices,
        years=1,
        annualized=False,
        tolerance_days=10,
    )

    assert not result.empty

    # Target 10/01/2023
    # Ultima quotazione precedente: 05/01/2023
    # Scostamento: 5 giorni

    expected = (120 / 105 - 1) * 100

    assert result.iloc[-1] == pytest.approx(expected)


# ==================================================
# TEST 15 - Tolleranza superata
# ==================================================

def test_tolerance_exceeded():

    dates = pd.to_datetime([
        "2023-01-01",
        "2024-01-20",
    ])

    prices = pd.Series(
        [100, 120],
        index=dates,
    )

    result = build_rolling_returns(
        prices,
        years=1,
        tolerance_days=10,
    )

    assert result.empty


# ==================================================
# TEST 16 - Tolleranza non valida
# ==================================================

@pytest.mark.parametrize(
    "tolerance",
    [-1, 2.5, True],
)
def test_invalid_tolerance(tolerance):

    prices = pd.Series(
        [100, 110],
        index=pd.to_datetime([
            "2024-01-01",
            "2025-01-01",
        ]),
    )

    with pytest.raises(ValueError):
        build_rolling_returns(
            prices,
            years=1,
            tolerance_days=tolerance,
        )


# ==================================================
# TEST 17 - Date duplicate
# ==================================================

def test_duplicate_dates():

    dates = pd.to_datetime([
        "2024-01-01",
        "2024-01-01",
        "2025-01-01",
    ])

    prices = pd.Series(
        [100, 105, 120],
        index=dates,
    )

    with pytest.raises(ValueError):
        build_rolling_returns(
            prices,
            years=1,
        )