import logging
import random
import time


MEDALS = ("Bronze", "Silver", "Gold")


def pick_medal(medal=None):
    if medal is not None and medal not in MEDALS:
        raise ValueError(f"Unknown medal: {medal}")
    selected = medal if medal is not None else random.choice(MEDALS)
    logging.info("Selected medal: %s", selected)
    return selected


def branch_for_medal(medal):
    if medal not in MEDALS:
        raise ValueError(f"Unknown medal: {medal}")
    return f"calc_{medal}"


def generate_delay(seconds):
    seconds = int(seconds)
    if not 0 <= seconds <= 120:
        raise ValueError("Delay must be between 0 and 120 seconds")
    logging.info("Sleeping for %s seconds", seconds)
    time.sleep(seconds)


def is_stale(age_seconds):
    logging.info("Latest record age: %.3f seconds (limit: 30)", age_seconds)
    return age_seconds < 0 or age_seconds > 30


def is_fresh(age_seconds):
    return 0 <= age_seconds <= 30
