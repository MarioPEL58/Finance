import pandas as pd
import pytest
import numpy as np

from services.benchmark import (
    align_benchmark_series,
    normalize_benchmark_series,
    calculate_benchmark_statistics,
    calculate_benchmark_volatility,
)
from services.benchmark import calculate_benchmark_risk

# ==================================================
# FIXTURE - Serie storiche sintetiche
# ==================================================

@pytest.fixture
def sample_series():

    portfolio_dates = pd.to_datetime([
        "2023-01-02",
        "2023-06-30",
        "2024-01-02",
        "2024-06-28",
        "2025-01-02",
    ])

    benchmark_dates = pd.to_datetime([
        "2023-01-02",
        "2023-07-03",
        "2024-01-02",
        "2024-07-01",
        "2025-01-02",
    ])

    portfolio = pd.Series(
        [100, 110, 120, 130, 150],
        index=portfolio_dates,
        dtype=float,
    )

    benchmark = pd.Series(
        [100, 105, 110, 115, 125],
        index=benchmark_dates,
        dtype=float,
    )

    return portfolio, benchmark


# ==================================================
# TEST 1 - Allineamento date comuni
# ==================================================

def test_align_common_dates(sample_series):

    portfolio, benchmark = sample_series

    result = align_benchmark_series(
        portfolio,
        benchmark,
    )

    expected_dates = pd.to_datetime([
        "2023-01-02",
        "2024-01-02",
        "2025-01-02",
    ])

    assert result.index.equals(expected_dates)

    assert list(result.columns) == [
        "Portfolio",
        "Benchmark",
    ]


# ==================================================
# TEST 2 - Valori dopo allineamento
# ==================================================

def test_align_values(sample_series):

    portfolio, benchmark = sample_series

    result = align_benchmark_series(
        portfolio,
        benchmark,
    )

    assert result["Portfolio"].tolist() == [
        100,
        120,
        150,
    ]

    assert result["Benchmark"].tolist() == [
        100,
        110,
        125,
    ]


# ==================================================
# TEST 3 - Normalizzazione a 100
# ==================================================

def test_normalization(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    assert normalized.iloc[0]["Portfolio"] == pytest.approx(100.0)
    assert normalized.iloc[0]["Benchmark"] == pytest.approx(100.0)


# ==================================================
# TEST 4 - Valori normalizzati
# ==================================================

def test_normalized_values(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    assert normalized["Portfolio"].iloc[-1] == pytest.approx(150.0)
    assert normalized["Benchmark"].iloc[-1] == pytest.approx(125.0)


# ==================================================
# TEST 5 - Rendimento cumulato
# ==================================================

def test_cumulative_returns(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    stats = calculate_benchmark_statistics(
        normalized
    )

    assert stats["Portfolio"]["cumulative_return"] == pytest.approx(50.0)
    assert stats["Benchmark"]["cumulative_return"] == pytest.approx(25.0)


# ==================================================
# TEST 6 - CAGR
# ==================================================

def test_cagr(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    stats = calculate_benchmark_statistics(
        normalized
    )

    years = (
        pd.Timestamp("2025-01-02")
        - pd.Timestamp("2023-01-02")
    ).days / 365.25

    expected_portfolio = (
        1.5 ** (1 / years) - 1
    ) * 100

    expected_benchmark = (
        1.25 ** (1 / years) - 1
    ) * 100

    assert stats["Portfolio"]["cagr"] == pytest.approx(
        expected_portfolio
    )

    assert stats["Benchmark"]["cagr"] == pytest.approx(
        expected_benchmark
    )


# ==================================================
# TEST 7 - Sovraperformance
# ==================================================

def test_outperformance(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    stats = calculate_benchmark_statistics(
        normalized
    )

    assert stats["outperformance"] == pytest.approx(
        25.0
    )


# ==================================================
# TEST 8 - Periodo comune
# ==================================================

def test_common_period(sample_series):

    portfolio, benchmark = sample_series

    aligned = align_benchmark_series(
        portfolio,
        benchmark,
    )

    normalized = normalize_benchmark_series(
        aligned
    )

    stats = calculate_benchmark_statistics(
        normalized
    )

    assert stats["period"]["start"] == pd.Timestamp(
        "2023-01-02"
    )

    assert stats["period"]["end"] == pd.Timestamp(
        "2025-01-02"
    )

    assert stats["period"]["observations"] == 3


# ==================================================
# TEST 9 - Nessuna data comune
# ==================================================

def test_no_common_dates():

    portfolio = pd.Series(
        [100, 110],
        index=pd.to_datetime([
            "2024-01-01",
            "2024-01-02",
        ]),
    )

    benchmark = pd.Series(
        [100, 120],
        index=pd.to_datetime([
            "2024-02-01",
            "2024-02-02",
        ]),
    )

    result = align_benchmark_series(
        portfolio,
        benchmark,
    )

    assert result.empty


# ==================================================
# TEST 10 - Storico insufficiente
# ==================================================

def test_insufficient_history():

    portfolio = pd.Series(
        [100],
        index=pd.to_datetime([
            "2024-01-01",
        ]),
    )

    benchmark = pd.Series(
        [120],
        index=pd.to_datetime([
            "2024-01-01",
        ]),
    )

    result = align_benchmark_series(
        portfolio,
        benchmark,
    )

    assert result.empty


# ==================================================
# TEST 11 - Prezzi non validi
# ==================================================

def test_invalid_prices():

    dates = pd.to_datetime([
        "2024-01-01",
        "2025-01-01",
    ])

    portfolio = pd.Series(
        [100, 0],
        index=dates,
    )

    benchmark = pd.Series(
        [100, 120],
        index=dates,
    )

    with pytest.raises(ValueError):
        align_benchmark_series(
            portfolio,
            benchmark,
        )


# ==================================================
# TEST 12 - Serie originali invariate
# ==================================================

def test_original_series_unchanged(sample_series):

    portfolio, benchmark = sample_series

    original_portfolio = portfolio.copy(deep=True)
    original_benchmark = benchmark.copy(deep=True)

    align_benchmark_series(
        portfolio,
        benchmark,
    )

    pd.testing.assert_series_equal(
        portfolio,
        original_portfolio,
    )

    pd.testing.assert_series_equal(
        benchmark,
        original_benchmark,
    )


# ==================================================
# TEST 13 - Normalizzazione DataFrame vuoto
# ==================================================

def test_normalize_empty():

    result = normalize_benchmark_series(
        pd.DataFrame()
    )

    assert result.empty


# ==================================================
# TEST 14 - Statistiche DataFrame vuoto
# ==================================================

def test_statistics_empty():

    result = calculate_benchmark_statistics(
        pd.DataFrame()
    )

    assert result == {}
# ==================================================
# TEST 15 - Maximum Drawdown portafoglio
# ==================================================

def test_risk_portfolio_max_drawdown():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 120, 90, 110, 105],
            "Benchmark": [100, 110, 105, 115, 120],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    # Dal massimo 120 al minimo successivo 90
    # Drawdown = (90 / 120 - 1) * 100 = -25%

    assert result["Portfolio"]["max_drawdown"] == pytest.approx(
        -25.0
    )


# ==================================================
# TEST 16 - Maximum Drawdown benchmark
# ==================================================

def test_risk_benchmark_max_drawdown():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 110, 120, 130, 140],
            "Benchmark": [100, 125, 100, 90, 110],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    # Dal massimo 125 al minimo successivo 90
    # Drawdown = (90 / 125 - 1) * 100 = -28%

    assert result["Benchmark"]["max_drawdown"] == pytest.approx(
        -28.0
    )


# ==================================================
# TEST 17 - Correlazione positiva perfetta
# ==================================================

def test_risk_perfect_positive_correlation():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    # Stessi rendimenti percentuali
    df = pd.DataFrame(
        {
            "Portfolio": [100, 110, 99, 118.8, 106.92],
            "Benchmark": [200, 220, 198, 237.6, 213.84],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result["correlation"] == pytest.approx(
        1.0
    )


# ==================================================
# TEST 18 - Correlazione negativa perfetta
# ==================================================

def test_risk_perfect_negative_correlation():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    # Rendimenti esattamente opposti
    portfolio_returns = [0.10, -0.05, 0.20, -0.10]

    benchmark_returns = [
        -r for r in portfolio_returns
    ]

    portfolio_prices = [100.0]
    benchmark_prices = [100.0]

    for rp, rb in zip(
        portfolio_returns,
        benchmark_returns,
    ):

        portfolio_prices.append(
            portfolio_prices[-1] * (1 + rp)
        )

        benchmark_prices.append(
            benchmark_prices[-1] * (1 + rb)
        )

    df = pd.DataFrame(
        {
            "Portfolio": portfolio_prices,
            "Benchmark": benchmark_prices,
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result["correlation"] == pytest.approx(
        -1.0
    )


# ==================================================
# TEST 19 - Serie costante
# ==================================================

def test_risk_constant_series():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 100, 100, 100, 100],
            "Benchmark": [100, 105, 110, 108, 115],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result["Portfolio"]["max_drawdown"] == pytest.approx(
        0.0
    )

    # Correlazione non definita per serie costante
    assert pd.isna(result["correlation"])


# ==================================================
# TEST 20 - Storico insufficiente
# ==================================================

def test_risk_insufficient_history():

    dates = pd.date_range(
        "2024-01-01",
        periods=2,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 110],
            "Benchmark": [100, 105],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result == {}


# ==================================================
# TEST 21 - DataFrame vuoto
# ==================================================

def test_risk_empty_dataframe():

    result = calculate_benchmark_risk(
        pd.DataFrame()
    )

    assert result == {}


# ==================================================
# TEST 22 - Colonne mancanti
# ==================================================

def test_risk_missing_columns():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 110, 120, 115, 125],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result == {}


# ==================================================
# TEST 23 - Prezzi non validi
# ==================================================

def test_risk_invalid_prices():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 110, 0, 115, 120],
            "Benchmark": [100, 105, 110, 115, 120],
        },
        index=dates,
    )

    result = calculate_benchmark_risk(df)

    assert result == {}


# ==================================================
# TEST 24 - Dati originali invariati
# ==================================================

def test_risk_original_dataframe_unchanged():

    dates = pd.date_range(
        "2024-01-01",
        periods=5,
        freq="D",
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100, 120, 90, 110, 105],
            "Benchmark": [100, 110, 105, 115, 120],
        },
        index=dates,
    )

    original = df.copy(deep=True)

    calculate_benchmark_risk(df)

    pd.testing.assert_frame_equal(
        df,
        original,
    )
# ==================================================
# TEST 25 - Volatilità giornaliera
# ==================================================

def test_volatility_daily():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=100,
    )

    portfolio_returns = np.array(
        [0.01, -0.01, 0.015, -0.005] * 25
    )

    benchmark_returns = np.array(
        [0.005, -0.005, 0.007, -0.003] * 25
    )

    portfolio_prices = 100 * np.cumprod(
        1 + portfolio_returns
    )

    benchmark_prices = 100 * np.cumprod(
        1 + benchmark_returns
    )

    df = pd.DataFrame(
        {
            "Portfolio": portfolio_prices,
            "Benchmark": benchmark_prices,
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    expected_portfolio = (
        pd.Series(portfolio_returns[1:]).std(ddof=1)
        * np.sqrt(252)
        * 100
    )

    expected_benchmark = (
        pd.Series(benchmark_returns[1:]).std(ddof=1)
        * np.sqrt(252)
        * 100
    )

    assert result["Portfolio"]["volatility"] == pytest.approx(
        expected_portfolio
    )

    assert result["Benchmark"]["volatility"] == pytest.approx(
        expected_benchmark
    )


# ==================================================
# TEST 26 - Serie costante
# ==================================================

def test_volatility_constant_series():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=50,
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100.0] * 50,
            "Benchmark": [100.0] * 50,
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result["Portfolio"]["volatility"] == pytest.approx(
        0.0
    )

    assert result["Benchmark"]["volatility"] == pytest.approx(
        0.0
    )


# ==================================================
# TEST 27 - Frequenza settimanale
# ==================================================

def test_volatility_weekly_rejected():

    dates = pd.date_range(
        "2024-01-05",
        periods=50,
        freq="W-FRI",
    )

    df = pd.DataFrame(
        {
            "Portfolio": np.linspace(100, 130, 50),
            "Benchmark": np.linspace(100, 120, 50),
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result == {}


# ==================================================
# TEST 28 - Lacuna temporale
# ==================================================

def test_volatility_large_gap_rejected():

    dates1 = pd.bdate_range(
        "2024-01-02",
        periods=30,
    )

    dates2 = pd.bdate_range(
        "2024-04-01",
        periods=30,
    )

    dates = dates1.append(dates2)

    df = pd.DataFrame(
        {
            "Portfolio": np.linspace(100, 140, 60),
            "Benchmark": np.linspace(100, 125, 60),
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result == {}


# ==================================================
# TEST 29 - Storico insufficiente
# ==================================================

def test_volatility_insufficient_history():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=10,
    )

    df = pd.DataFrame(
        {
            "Portfolio": np.linspace(100, 110, 10),
            "Benchmark": np.linspace(100, 105, 10),
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result == {}


# ==================================================
# TEST 30 - DataFrame vuoto
# ==================================================

def test_volatility_empty():

    result = calculate_benchmark_volatility(
        pd.DataFrame()
    )

    assert result == {}


# ==================================================
# TEST 31 - Prezzi non validi
# ==================================================

def test_volatility_invalid_prices():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=30,
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100.0] * 29 + [0.0],
            "Benchmark": [100.0] * 30,
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result == {}


# ==================================================
# TEST 32 - Date duplicate
# ==================================================

def test_volatility_duplicate_dates():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=30,
    )

    dates = dates.insert(
        10,
        dates[10],
    )

    df = pd.DataFrame(
        {
            "Portfolio": [100.0] * 31,
            "Benchmark": [100.0] * 31,
        },
        index=dates,
    )

    result = calculate_benchmark_volatility(df)

    assert result == {}


# ==================================================
# TEST 33 - Dati originali invariati
# ==================================================

def test_volatility_original_unchanged():

    dates = pd.bdate_range(
        "2024-01-02",
        periods=50,
    )

    df = pd.DataFrame(
        {
            "Portfolio": np.linspace(100, 130, 50),
            "Benchmark": np.linspace(100, 120, 50),
        },
        index=dates,
    )

    original = df.copy(deep=True)

    calculate_benchmark_volatility(df)

    pd.testing.assert_frame_equal(
        df,
        original,
    )