import re


def parse_portfolio(symbol):

    portfolio = []

    if "+" not in symbol:

        portfolio.append(
            (symbol, 1.0)
        )

        return portfolio

    parts = symbol.split("+")

    for part in parts:

        part = part.strip()

        match = re.match(
            r"(\d+(?:\.\d+)?)%\s*([A-Z0-9\.\-\^=]+)",
            part
        )

        if not match:

            raise ValueError(
                f"Formula non valida: {part}"
            )

        weight = (
            float(match.group(1))
            / 100
        )

        ticker = match.group(2)

        portfolio.append(
            (ticker, weight)
        )

    total_weight = sum(
        weight
        for _, weight in portfolio
    )

    if abs(total_weight - 1) > 0.001:

        raise ValueError(
            f"I pesi devono sommare 100%. Attuale: {total_weight*100:.1f}%"
        )

    return portfolio