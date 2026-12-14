"""Checks the Cognito login token that the console sends with every API call."""

from functools import lru_cache

import jwt
from fastapi import HTTPException, Request

from .config import settings


@lru_cache
def _keys(issuer: str) -> jwt.PyJWKClient:
    return jwt.PyJWKClient(f"{issuer}/.well-known/jwks.json", timeout=10)


def require_login(request: Request) -> None:
    # With no Cognito settings there is no login: that is for local use only, where the app listens on 127.0.0.1
    if not (settings.cognito_user_pool_id or settings.cognito_client_id) or request.url.path == "/api/health":
        return
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    issuer = f"https://cognito-idp.{settings.aws_region}.amazonaws.com/{settings.cognito_user_pool_id}"
    try:
        if scheme.lower() != "bearer":
            raise jwt.InvalidTokenError("No bearer token")
        claims = jwt.decode(
            token,
            _keys(issuer).get_signing_key_from_jwt(token).key,
            algorithms=["RS256"],
            issuer=issuer,
            options={"require": ["exp", "iss"]},
        )
        # Cognito access tokens have no "aud": the app client is in "client_id"
        if claims.get("token_use") != "access" or claims.get("client_id") != settings.cognito_client_id:
            raise jwt.InvalidTokenError("Token is for another app")
    except jwt.PyJWKClientConnectionError as e:
        raise HTTPException(status_code=503, detail="The login service can't be reached. Please try again.") from e
    except jwt.PyJWTError as e:
        raise HTTPException(status_code=401, detail="Please sign in.", headers={"WWW-Authenticate": "Bearer"}) from e
