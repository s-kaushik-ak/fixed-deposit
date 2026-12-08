from decimal import Decimal, ROUND_HALF_UP, localcontext


def calculate_maturity(principal, annual_rate_percent, tenure_months,
                       compounding_frequency, deductions=None):
    periods_per_year = {"monthly": 12, "quarterly": 4, "annual": 1}
    frequency = periods_per_year[compounding_frequency]
    periods, remaining_months = divmod(tenure_months, 12 // frequency)

    if remaining_months:
        raise ValueError("The tenure must contain whole compounding periods.")

    with localcontext() as context:
        context.prec = 40
        principal = Decimal(str(principal))
        rate = Decimal(str(annual_rate_percent)) / (100 * frequency)
        gross = (principal * (1 + rate) ** periods).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        net = None if deductions is None else gross - Decimal(str(deductions))

    return gross, net