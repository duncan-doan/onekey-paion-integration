"""Shared CLI dispatch. Each country has its own Dataverse job and watermark."""

import logging
from collections.abc import Callable

logger = logging.getLogger(__name__)


def run_country_jobs(codes: str, run: Callable[[str], int]) -> int:
    countries = dict.fromkeys(code.strip().upper() for code in codes.split(",") if code.strip())
    if not countries:
        logger.error("Specify at least one country with --codbase")
        return 1
    failed = []
    for country in countries:
        if len(country) != 3 or not country.isascii() or not country.isalpha():
            logger.error("Invalid OneKey country code %r", country)
            failed.append(country)
            continue
        try:
            status = run(country)
        except Exception:
            logger.exception("Sync failed for %s", country)
            status = 1
        if status:
            failed.append(country)
    if failed:
        logger.error("Failed countries: %s", ", ".join(failed))
    return int(bool(failed))
