"""Resolve a signed principal or the legacy local service identity."""
import hmac
import os
from dataclasses import dataclass

import jwt
from fastapi import Depends, Header, HTTPException


@dataclass(frozen=True)
class Principal:
    actor: str
    writable: bool


def authenticated(authorization: str | None = Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Platform token required")
    token = authorization[7:]
    key = os.getenv("CONTROL_JWT_PUBLIC_KEY")
    if key:
        issuer = os.getenv("CONTROL_JWT_ISSUER")
        if not issuer:
            raise HTTPException(503, "Platform issuer missing")
        try:
            claims = jwt.decode(token, key.replace("\\n", "\n"), algorithms=["RS256"], issuer=issuer,
                                audience="financial-control",
                                options={"require": ["iss", "sub", "exp", "iat", "aud"]})
        except (jwt.PyJWTError, ValueError, TypeError) as exc:
            raise HTTPException(401, "Invalid platform token") from exc
        sub = claims["sub"]
        scope = claims.get("scope")
        if not isinstance(sub, str) or not sub.strip() or len(sub) > 200 or "\x00" in sub:
            raise HTTPException(401, "Invalid platform subject")
        scopes = scope.split() if isinstance(scope, str) else []
        if not {"control:read", "control:write"}.intersection(scopes):
            raise HTTPException(403, "Platform scope required")
        return Principal("jwt:" + sub, "control:write" in scopes)
    for role in ("operator", "reader"):
        expected = os.getenv(f"PLATFORM_{role.upper()}_TOKEN")
        if expected and hmac.compare_digest(token.encode(), expected.encode()):
            return Principal(role, role == "operator")
    raise HTTPException(401, "Platform token required")


def operator(actor=Depends(authenticated)):
    if not actor.writable:
        raise HTTPException(403, "Operator role required")
    return actor.actor
