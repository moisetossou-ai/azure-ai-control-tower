from __future__ import annotations

import logging
import os
from functools import lru_cache
from typing import Annotated, Any

import jwt
from fastapi import Depends, HTTPException, Security, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jwt import PyJWKClient

logger = logging.getLogger("ControlTower-Security")

security = HTTPBearer(auto_error=False)

_ADMIN_AND_MANAGER_ROLES = {
    "Admin.All",
    "Fleet.Admin.All",
    "Operations.Manager",
    "Fleet.Operations.Manager",
}


@lru_cache(maxsize=4)
def _get_cached_jwks_client(tenant_id: str) -> PyJWKClient:
    """Singleton JWKS avec cache de clés publiques (évite un appel HTTPS par requête)."""
    jwks_url = f"https://login.microsoftonline.com/{tenant_id}/discovery/v2.0/keys"
    return PyJWKClient(
        jwks_url,
        cache_keys=True,
        max_cached_keys=16,
        lifespan=3600,
        timeout=5,
    )


def verify_azure_token(
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Security(security)
    ] = None,
) -> dict[str, Any]:
    """Valide le jeton Entra ID en mode Fail-Closed (sans auto-promotion RBAC)."""
    if not credentials or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="En-tête d'autorisation manquant. Connexion requise.",
        )

    token = credentials.credentials
    tenant_id = str(os.getenv("ENTRA_TENANT_ID") or "").strip()
    client_id = str(os.getenv("ENTRA_CLIENT_ID") or "").strip()

    if not tenant_id or not client_id:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Erreur de configuration serveur (OIDC).",
        )

    jwks_client = _get_cached_jwks_client(tenant_id)

    try:
        signing_key = jwks_client.get_signing_key_from_jwt(token)
        valid_issuers = [
            f"https://login.microsoftonline.com/{tenant_id}/v2.0",
            f"https://sts.windows.net/{tenant_id}/",
        ]
        payload: dict[str, Any] = jwt.decode(
            token,
            signing_key.key,
            algorithms=["RS256"],
            audience=[client_id, f"api://{client_id}"],
            issuer=valid_issuers,
            leeway=30,
            options={
                "verify_signature": True,
                "verify_aud": True,
                "verify_iss": True,
                "verify_exp": True,
                "verify_nbf": True,
                "require": ["exp", "iss", "aud"],
            },
        )

        token_tid = str(payload.get("tid") or "").strip().lower()
        if token_tid and token_tid != tenant_id.lower():
            logger.warning("Rejet jeton hors-tenant : tid=%s", token_tid)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Jeton refusé (tenant non autorisé).",
            )

        # Identifiant vérifié uniquement (exclusion stricte du claim 'name' modifiable)
        verified_id = (
            payload.get("oid")
            or payload.get("preferred_username")
            or payload.get("upn")
            or payload.get("email")
            or payload.get("sub")
        )
        payload["verified_identifier"] = str(verified_id or "").strip().lower()
        return payload

    except HTTPException:
        raise
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Jeton expiré."
        ) from exc
    except (jwt.InvalidAudienceError, jwt.InvalidIssuerError) as exc:
        logger.warning("Rejet strict JWKS (%s): %s", type(exc).__name__, exc)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Jeton invalide (émetteur/audience).",
        ) from exc
    except (jwt.PyJWTError, ValueError, TypeError, KeyError, RuntimeError) as exc:
        logger.error("Rejet de sécurité JWT : %s", exc)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Jeton invalide ou falsifié.",
        ) from exc


def require_admin_or_manager(
    payload: Annotated[dict[str, Any], Depends(verify_azure_token)],
) -> dict[str, Any]:
    raw_roles = payload.get("roles") or []
    roles = {
        str(r).strip()
        for r in (raw_roles if isinstance(raw_roles, list) else [raw_roles])
        if str(r).strip()
    }
    env_admin_oid = str(os.getenv("ADMIN_USER_OBJECT_ID") or "").strip().lower()
    token_oid = str(payload.get("oid") or "").strip().lower()
    if env_admin_oid and token_oid and token_oid == env_admin_oid:
        roles.add("Admin.All")

    if not (roles & _ADMIN_AND_MANAGER_ROLES):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Privilèges insuffisants."
        )
    return payload
