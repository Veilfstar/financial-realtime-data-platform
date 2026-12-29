"""Small, process-local clients for the metric service."""
import hashlib
import hmac
import json
import os
from functools import lru_cache

import jwt
import redis
from psycopg_pool import ConnectionPool


@lru_cache(maxsize=2)
def registry_pool(dsn):
    return ConnectionPool(dsn, min_size=0, max_size=4, timeout=5,
                          kwargs={"connect_timeout": 5, "options": "-c statement_timeout=5000"},
                          check=ConnectionPool.check_connection)


def authorized(header, domain):
    if domain not in {"loan", "card"} or not header or not header.startswith("Bearer "):
        return False
    key = os.getenv("METRIC_JWT_PUBLIC_KEY")
    if not key:
        expected = os.getenv(f"{domain.upper()}_METRIC_TOKEN")
        return bool(expected and hmac.compare_digest(header[7:].encode(), expected.encode()))
    issuer = os.getenv("METRIC_JWT_ISSUER")
    if not issuer:
        return False
    try:
        claims = jwt.decode(header[7:], key.replace("\\n", "\n"), algorithms=["RS256"], issuer=issuer,
                            audience="financial-metrics", options={"require": ["sub", "exp", "iat", "iss", "aud"]})
    except (jwt.PyJWTError, TypeError, ValueError):
        return False
    scope = claims.get("scope")
    return bool(claims.get("sub") and isinstance(scope, str) and f"{domain}:read" in scope.split()
                and (domain != "loan" or (claims.get("tenant_id") and
                     claims["tenant_id"] == os.getenv("LOAN_TENANT_ID"))))


@lru_cache(maxsize=1)
def client(url):
    return redis.Redis.from_url(url, socket_connect_timeout=0.3, socket_timeout=0.3, retry_on_timeout=False)


def cache_key(entry, request, dimension, publications):
    if entry.metric.engine != "trino" or request.allow_provisional or not os.getenv("METRIC_REDIS_URL"):
        return None
    payload = [entry.checksum, entry.version, request.model_dump(mode="json"), dimension,
               sorted((str(k), str(v[0]), str(v[1])) for k, v in publications.items())]
    return "metrics:v1:" + hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def cached(key, result=None):
    if not key:
        return None
    try:
        cache = client(os.environ["METRIC_REDIS_URL"])
        if result is None:
            data = cache.get(key)
            return json.loads(data) if data else None
        cache.setex(key, 300, json.dumps(result, default=str))
    except (redis.RedisError, ValueError, OSError):
        return None
