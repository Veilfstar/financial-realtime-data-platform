"""Versioned shadow rules over authorization histories; all money is in VND."""

import re
from dataclasses import dataclass, field, fields
from hashlib import sha256

MINUTE = 60_000


@dataclass(frozen=True)
class RulePolicy:
    version: str = "card-shadow-1"
    large_amount: dict = field(default_factory=lambda: {"atm": 10_000_000, "ecom": 15_000_000, "pos": 30_000_000})
    deviation_ratio: int = 5
    minimum_history: int = 5
    velocity_count: int = 10
    small_amount: int = 30_000
    small_count: int = 6
    allowed_disorder_ms: int = 30 * MINUTE

    @classmethod
    def from_config(cls, config):
        if not isinstance(config, dict) or set(config) != {setting.name for setting in fields(cls)}:
            raise ValueError("A published policy must declare all rule settings")
        version = config["version"]
        levels = config["large_amount"]
        if not isinstance(version, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}", version):
            raise ValueError("Invalid rule version identifier")
        if not isinstance(levels, dict) or set(levels) != {"atm", "ecom", "pos"}:
            raise ValueError("Thresholds are required for ATM, e-commerce and POS")
        positive = [*levels.values(), *(value for key, value in config.items()
                                         if key not in {"version", "large_amount"})]
        if any(type(value) is not int or value < 1 for value in positive):
            raise ValueError("Rule parameters must be positive integers")
        if config["allowed_disorder_ms"] > 60 * MINUTE:
            raise ValueError("Disorder allowance exceeds the retention budget")
        return cls(**config)


def matches(policy, current, history):
    auth_id, amount, ts, channel = current
    prior = [(value, clock) for identifier, value, clock, _ in history
             if identifier != auth_id and ts - 60 * MINUTE <= clock < ts]
    hour_total = sum(value for value, clock in prior)
    rules = []
    if channel in policy.large_amount and amount >= policy.large_amount[channel]:
        rules.append("large_amount")
    if (len(prior) >= policy.minimum_history and hour_total > 0
            and amount * len(prior) >= policy.deviation_ratio * hour_total):
        rules.append("spend_deviation")
    if 1 + sum(clock >= ts - 5 * MINUTE for _, clock in prior) >= policy.velocity_count:
        rules.append("velocity_5m")
    if amount <= policy.small_amount and 1 + sum(
        value <= policy.small_amount and clock >= ts - 10 * MINUTE for value, clock in prior
    ) >= policy.small_count:
        rules.append("small_payment_10m")
    return rules


def alert_id(auth_id, version, rule):
    return sha256(f"{auth_id}|{version}|{rule}".encode()).hexdigest()
