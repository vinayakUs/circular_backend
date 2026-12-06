"""Routes for login, MFA, sessions, persona selection, and CAPTCHA."""
from __future__ import annotations

import base64
import logging
from datetime import datetime, timedelta, timezone
from uuid import UUID

from flask import Response, g, jsonify, make_response, request
import psycopg2

from app.auth.session.cookie import clear_auth_cookies, get_csrf_cookie, get_refresh_token, set_auth_cookies
from app.auth.session.csrf import CSRF_HEADER, CsrfTokenService
from app.auth.session.make_services import get_refresh_token_service
from app.auth.session.principal import resolve_principal
from app.auth.session.refresh_token_service import RefreshTokenInvalidError, RefreshTokenReuseError
from config import Config

from app.auth.captcha.captcha_service import get_captcha_service
from app.auth.ldap_auth import LDAPAuth, require_auth
from db.postgres_client import get_postgres_client
from ingestion.repository.properties_repository import PropertiesRepository
from ingestion.repository.users_repository import UsersRepository

logger = logging.getLogger(__name__)


def _user_payload(username: str) -> dict:
    """The user object returned by both /session and /mfa/verify."""
    db_client = get_postgres_client()
    users_repo = UsersRepository(db_pool=db_client.get_pool())
    properties_repo = PropertiesRepository(db_pool=db_client.get_pool())

    user = users_repo.get_user(username)
    if not user:
        return {
            "username": username,
            "department": None,
            "persona_slug": None,
            "persona": None,
        }

    dept = properties_repo.get_by_id(user.department_id)

    persona_obj = None
    if user.persona_slug:
        from app.services.personas import get_personas
        for p in get_personas():
            if p.slug == user.persona_slug:
                persona_obj = p.model_dump()
                break

    return {
        "username": username,
        "user_db_id": str(user.id),
        "department_id": str(user.department_id),
        "department": dept.name if dept else None,
        "email": user.email,
        "name": user.name,
        "persona_slug": user.persona_slug,
        "persona": persona_obj,
    }


def _anonymous_response():
    """Return a 401 response and clear the session cookies."""
    resp = make_response(jsonify({"error": "Not authenticated"}), 401)
    resp.headers["Cache-Control"] = "no-store"
    return clear_auth_cookies(resp)


def _session_response(username: str, *, refreshed: bool, csrf_token: str) -> Response:
    expiry = datetime.now(timezone.utc) + timedelta(minutes=Config.JWT_EXPIRATION_MINUTES)
    response = jsonify({
        "authenticated": True,
        "refreshed": refreshed,
        "access_expires_at": expiry.isoformat(),
        "csrf_token": csrf_token,
        "user": _user_payload(username),
    })
    response.headers["Cache-Control"] = "no-store"
    return response


def _session_response_with_cookies(
    username: str, *, access_token: str, refresh_token: str
) -> Response:
    csrf_token = CsrfTokenService().issue()
    response = _session_response(username, refreshed=True, csrf_token=csrf_token)
    return set_auth_cookies(
        response,
        access_token=access_token,
        refresh_token=refresh_token,
        csrf_token=csrf_token,
    )


def register_routes(app) -> None:
    @app.post("/api/auth/login")
    def login():
        body = request.get_json() or {}
        username = body.get("username", "").strip()
        password = body.get("password", "")
        captcha_id = body.get("captcha_id", "").strip()
        captcha_answer = body.get("captcha_answer", "")

        if not username or not password:
            return {"error": "Username and password are required."}, 400

        # Verify CAPTCHA before contacting LDAP to limit automated login attempts.
        if not captcha_id or not captcha_answer:
            return {"error": "Invalid or expired CAPTCHA"}, 401
        try:
            captcha_uuid = UUID(captcha_id)
        except (ValueError, AttributeError):
            return {"error": "Invalid or expired CAPTCHA"}, 401
        if not get_captcha_service().verify(captcha_uuid, captcha_answer):
            return {"error": "Invalid or expired CAPTCHA"}, 401

        auth = LDAPAuth()
        try:
            if not auth.authenticate(username, password):
                return {"error": "Invalid credentials"}, 401
        except Exception:
            logger.exception("LDAP auth error for %s", username)
            return {"error": "Auth service error"}, 500

        db_client = get_postgres_client()
        users_repo = UsersRepository(db_pool=db_client.get_pool())
        try:
            user = users_repo.get_user(username)
            user_db_id = str(user.id) if user else None
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            logger.error("DB unavailable during login for %s: %s", username, e)
            return {"error": "Service temporarily unavailable"}, 503

        # Protected routes require a provisioned database user.
        if not user_db_id:
            logger.warning(
                "LDAP user %s has no row in users table; refusing login", username
            )
            return {"error": "User not provisioned in DB"}, 403

        from app.auth.mfa.make_services import get_mfa_services
        _, pending_token_service = get_mfa_services()
        try:
            mfa_token = pending_token_service.mint(
                user_db_id=user_db_id,
                issued_ip=request.remote_addr,
                issued_user_agent=request.headers.get("User-Agent", ""),
            )
        except Exception:
            logger.exception("MFA pending_token mint failed for %s", username)
            return {"error": "Service temporarily unavailable"}, 503

        channels = []
        if user.email:
            channels.append("email")
        if user.phone_e164 and user.phone_verified_at:
            channels.append("sms")

        return {
            "mfa_required": True,
            "mfa_token": mfa_token,
            "channels": channels,
            "otp_length": 6,
            "ttl_seconds": 300,
        }, 200


    @app.post("/api/auth/mfa/verify")
    def mfa_verify():
        """Verify the one-time code and issue session cookies."""
        body = request.get_json() or {}
        mfa_token = (body.get("mfa_token") or "").strip()
        otp = (body.get("otp") or "").strip()

        if not mfa_token or not otp:
            return {"error": "Invalid credentials or verification code"}, 401

        from app.auth.mfa.make_services import get_mfa_services
        challenge_service, pending_token_service = get_mfa_services()

        pending = pending_token_service.verify(mfa_token)
        if pending is None:
            return {"error": "Invalid credentials or verification code"}, 401

        outcome = challenge_service.verify(
            user_db_id=pending.user_db_id,
            code=otp,
        )

        if not outcome.success:
            if outcome.locked:
                return {"error": "Too many attempts; request a new code"}, 423
            # Use the same response for missing, expired, consumed, or incorrect codes.
            return {"error": "Invalid credentials or verification code"}, 401

        pending_token_service.consume(pending.token_id)

        db_client = get_postgres_client()
        users_repo = UsersRepository(db_pool=db_client.get_pool())
        user = users_repo.get_by_uuid(str(pending.user_db_id))
        if user is None or user.is_deleted:
            return {"error": "User not authorized"}, 403

        # Each successful login starts a new refresh-token family.
        access_token = LDAPAuth().create_token(user.user_id, str(user.id))
        refresh_token, _ = get_refresh_token_service().issue(
            user_db_id=user.id,
            issued_ip=request.remote_addr,
            issued_user_agent=request.headers.get("User-Agent", ""),
        )
        return _session_response_with_cookies(
            user.user_id, access_token=access_token, refresh_token=refresh_token
        )

    @app.post("/api/auth/mfa/request")
    def mfa_request():
        """Send the same one-time code through each requested channel the user has configured."""
        body = request.get_json() or {}
        mfa_token = (body.get("mfa_token") or "").strip()
        channels = body.get("channels") or []

        if not mfa_token:
            return {"error": "Invalid credentials or verification code"}, 401
        if not isinstance(channels, list) or not channels:
            return {"error": "channels must be a non-empty list"}, 400
        if any(c not in {"email", "sms"} for c in channels):
            return {"error": "Invalid channel"}, 400

        from app.auth.mfa.make_services import get_mfa_services
        challenge_service, pending_token_service = get_mfa_services()

        pending = pending_token_service.verify(mfa_token)
        if pending is None:
            return {"error": "Invalid credentials or verification code"}, 401

        try:
            enabled = challenge_service.issue(
                user_db_id=pending.user_db_id,
                channels=channels,
            )
        except Exception:
            logger.exception(
                "mfa_request issue failed for user=%s", pending.user_db_id
            )
            return {"error": "Service temporarily unavailable"}, 503

        if not enabled:
            return {"error": "No available channels"}, 400

        return {
            "sent": True,
            "channels": enabled,
            "ttl_seconds": 300,
        }, 200

    @app.get("/api/auth/captcha/new")
    def new_captcha():
        """Return a new challenge ID and the rendered CAPTCHA as a PNG data URL."""
        challenge, png_bytes = get_captcha_service().new_challenge()
        image_data = (
            "data:image/png;base64," + base64.b64encode(png_bytes).decode("ascii")
        )
        return {
            "challenge_id": str(challenge.id),
            "image_data": image_data,
        }, 200

    @app.get("/api/auth/session")
    def auth_session():
        """Return the active session or try to refresh it when the access token expires."""
        principal = resolve_principal()

        if principal is not None and not principal.expired:
            csrf_token = get_csrf_cookie() or CsrfTokenService().issue()
            return _session_response(
                principal.username, refreshed=False, csrf_token=csrf_token
            )

        refresh_plaintext = get_refresh_token()
        if not refresh_plaintext:
            return _anonymous_response()

        try:
            new_refresh, record = get_refresh_token_service().rotate(
                plaintext_token=refresh_plaintext,
                issued_ip=request.remote_addr,
                issued_user_agent=request.headers.get("User-Agent", ""),
            )
        except RefreshTokenReuseError as exc:
            logger.warning("Session refresh blocked, token reuse: %s", exc)
            return _anonymous_response()
        except RefreshTokenInvalidError as exc:
            logger.info("Session refresh failed, not recoverable: %s", exc)
            return _anonymous_response()

        # get_by_uuid excludes soft-deleted users from session refresh.
        users_repo = UsersRepository(db_pool=get_postgres_client().get_pool())
        user = users_repo.get_by_uuid(record.user_db_id)
        if user is None:
            return _anonymous_response()

        access_token = LDAPAuth().create_token(user.user_id, str(user.id))
        return _session_response_with_cookies(
            user.user_id, access_token=access_token, refresh_token=new_refresh
        )

    @app.post("/api/auth/logout")
    def logout():
        """End the session and clear its cookies, even when the access token has expired."""
        refresh_plaintext = get_refresh_token()

        if refresh_plaintext:
            header_value = request.headers.get(CSRF_HEADER)
            if not CsrfTokenService().validate(get_csrf_cookie(), header_value):
                return {"error": "CSRF validation failed"}, 403
            try:
                get_refresh_token_service().revoke(refresh_plaintext)
            except Exception:
                # Clear cookies even if server-side revocation fails.
                logger.exception("Refresh token revoke failed during logout")

        resp = make_response("", 204)
        return clear_auth_cookies(resp)

    @app.put("/api/auth/me/persona")
    @require_auth
    def set_my_persona():
        """Set the persona from its configured slug. A null slug clears the selection."""
        body = request.get_json(silent=True) or {}
        slug = body.get("slug")

        if slug is not None:
            from app.services.personas import get_personas
            valid_slugs = {p.slug for p in get_personas()}
            if slug not in valid_slugs:
                return {
                    "error": f"Unknown persona slug: {slug!r}. "
                             f"Must be one of: {sorted(valid_slugs)}"
                }, 400

        users_repo = UsersRepository(db_pool=get_postgres_client().get_pool())
        users_repo.set_persona_slug(UUID(g.user_db_id), slug)

        logger.info("User %s set persona_slug=%s", g.current_user, slug)
        return "", 204
