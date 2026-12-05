"""Verify immutable versions and activation rollback in the real registry database."""

import os
from dataclasses import asdict, replace

import psycopg

from catalog import CATALOG
from registry import activate, builtin, checksum, publish


def main():
    with psycopg.connect(os.environ["METRIC_REGISTRY_ADMIN_DSN"]) as db:
        key = "card.settled_count"
        base = builtin(key, CATALOG[key])
        with db.transaction(force_rollback=True):
            active = db.execute("SELECT version FROM semantic.active_metric WHERE metric_id=%s", (key,)).fetchone()[0]
            version = db.execute("SELECT max(version)+1 FROM semantic.metric_definition WHERE metric_id=%s",
                                 (key,)).fetchone()[0]
            candidate = replace(base, version=version)
            publish(db, candidate)
            activate(db, key, version)
            assert db.execute("SELECT version FROM semantic.active_metric WHERE metric_id=%s", (key,)).fetchone() == (version,)
            changed = replace(candidate.metric, numerator="count(DISTINCT transaction_id)")
            try:
                publish(db, replace(candidate, metric=changed, checksum=checksum(asdict(changed))))
            except ValueError:
                pass
            else:
                raise AssertionError("Same-version definition changed")
            activate(db, key, active)
            assert db.execute("SELECT version FROM semantic.active_metric WHERE metric_id=%s", (key,)).fetchone() == (active,)
    print("PostgreSQL immutable version, activation and rollback verified")


if __name__ == "__main__":
    main()
