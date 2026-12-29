import pandas as pd
import pytest

from services.seasonality import (
    build_drawdown_dataframe,
    build_drawdown_statistics,
)


# --------------------------------------------------
# Serie storica di test
# --------------------------------------------------

@pytest.fixture
def sample_prices():

    dates = pd.bdate_range(
        start="2025-01-02",
        periods=10,
    )

    prices = [
        100,
        110,
        99,
        105,
        110,
        120,
        108,
        114,
        120,
        115,
    ]

    return pd.Series(
        prices,
        index=dates,
        dtype=float,
    )


# --------------------------------------------------
# Test 1 - Calcolo Drawdown
# --------------------------------------------------

def test_drawdown_values(sample_prices):

    result = build_drawdown_dataframe(sample_prices)

    expected = [
        0.0,
        0.0,
        -10.0,
        -4.5454545,
        0.0,
        0.0,
        -10.0,
        -5.0,
        0.0,
        -4.1666667,
    ]

    assert result["Drawdown"].tolist() == pytest.approx(
        expected,
        abs=1e-5,
    )


# --------------------------------------------------
# Test 2 - Maximum Drawdown
# --------------------------------------------------

def test_max_drawdown(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    assert stats["max_drawdown"] == pytest.approx(-10.0)


# --------------------------------------------------
# Test 3 - Drawdown corrente
# --------------------------------------------------

def test_current_drawdown(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    assert stats["current_drawdown"] == pytest.approx(
        -4.1666667,
        abs=1e-5,
    )


# --------------------------------------------------
# Test 4 - Maximum Drawdown ultimi 12 mesi
# --------------------------------------------------

def test_max_drawdown_12m(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    assert stats["max_drawdown_12m"] == pytest.approx(
        -10.0
    )


# --------------------------------------------------
# Test 5 - Tempo massimo di recupero
# --------------------------------------------------

def test_max_recovery_days(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    # Primo recupero: posizione 1 -> 4 = 3 sedute
    # Secondo recupero: posizione 5 -> 8 = 3 sedute

    assert stats["max_recovery_days"] == 3


# --------------------------------------------------
# Test 6 - Ultimo recupero
# --------------------------------------------------

def test_last_recovery_days(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    assert stats["last_recovery_days"] == 3


# --------------------------------------------------
# Test 7 - Durata Drawdown corrente
# --------------------------------------------------

def test_current_duration(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    # Ultimo massimo alla posizione 8
    # Ultima osservazione alla posizione 9

    assert stats["current_duration"] == 1


# --------------------------------------------------
# Test 8 - Date dei marcatori
# --------------------------------------------------

def test_marker_dates(sample_prices):

    dd = build_drawdown_dataframe(sample_prices)

    stats = build_drawdown_statistics(
        sample_prices,
        dd,
    )

    assert stats["max_drawdown_date"] == sample_prices.index[2]

    assert stats["max_drawdown_12m_date"] == sample_prices.index[2]

    assert stats["current_drawdown_date"] == sample_prices.index[-1]


# --------------------------------------------------
# Test 9 - Serie vuota
# --------------------------------------------------

def test_empty_prices():

    prices = pd.Series(
        dtype=float,
        index=pd.DatetimeIndex([]),
    )

    dd = build_drawdown_dataframe(prices)

    assert dd.empty


# --------------------------------------------------
# Test 10 - Prezzi sempre crescenti
# --------------------------------------------------

def test_always_increasing_prices():

    dates = pd.bdate_range(
        start="2025-01-02",
        periods=5,
    )

    prices = pd.Series(
        [100, 105, 110, 115, 120],
        index=dates,
        dtype=float,
    )

    dd = build_drawdown_dataframe(prices)

    stats = build_drawdown_statistics(
        prices,
        dd,
    )

    assert stats["max_drawdown"] == 0
    assert stats["current_drawdown"] == 0
    assert stats["current_duration"] == 0
    assert stats["max_recovery_days"] == 0
    assert stats["last_recovery_days"] is None