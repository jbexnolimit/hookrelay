"""Encryption helpers for webhook endpoint signing secrets."""

import hashlib
import hmac
import math
import re
import secrets
import time

from cryptography.fernet import Fernet, InvalidToken
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured


def _fernet():
    key = settings.HOOKRELAY_ENDPOINT_ENCRYPTION_KEY
    if not key:
        raise ImproperlyConfigured(
            "HOOKRELAY_ENDPOINT_ENCRYPTION_KEY must be configured to use webhook signing."
        )
    try:
        return Fernet(key.encode("ascii"))
    except (ValueError, UnicodeEncodeError) as exc:
        raise ImproperlyConfigured(
            "HOOKRELAY_ENDPOINT_ENCRYPTION_KEY is not a valid Fernet key."
        ) from exc


def generate_signing_secret():
    """Return a cryptographically random URL-safe secret."""
    return secrets.token_urlsafe(32)


def encrypt_signing_secret(secret):
    return _fernet().encrypt(secret.encode("utf-8")).decode("ascii")


def decrypt_signing_secret(encrypted_secret):
    try:
        return _fernet().decrypt(encrypted_secret.encode("ascii")).decode("utf-8")
    except (InvalidToken, UnicodeEncodeError, UnicodeDecodeError) as exc:
        raise ImproperlyConfigured(
            "The webhook signing secret could not be decrypted; verify the encryption key."
        ) from exc


def verify_webhook_signature(
    secret,
    timestamp,
    delivery_id,
    signature,
    body,
    *,
    now=None,
    tolerance_seconds=300,
):
    """Verify a HookRelay v1 HMAC-SHA256 signature against raw body bytes."""
    if not isinstance(secret, str) or not secret:
        return False
    if not isinstance(timestamp, str) or not re.fullmatch(
        r"[0-9]{1,20}", timestamp
    ):
        return False
    if (
        isinstance(delivery_id, bool)
        or not isinstance(delivery_id, (str, int))
        or not re.fullmatch(r"[1-9][0-9]*", str(delivery_id))
    ):
        return False
    if not isinstance(signature, str) or not re.fullmatch(
        r"v1=[0-9a-f]{64}", signature
    ):
        return False
    if not isinstance(body, bytes):
        return False
    if (
        isinstance(tolerance_seconds, bool)
        or not isinstance(tolerance_seconds, (int, float))
        or (
            isinstance(tolerance_seconds, float)
            and not math.isfinite(tolerance_seconds)
        )
        or tolerance_seconds < 0
    ):
        return False

    current_time = time.time() if now is None else now
    if (
        isinstance(current_time, bool)
        or not isinstance(current_time, (int, float))
        or (
            isinstance(current_time, float)
            and not math.isfinite(current_time)
        )
    ):
        return False

    try:
        timestamp_value = int(timestamp)
        secret_bytes = secret.encode("utf-8")
    except (ValueError, UnicodeEncodeError):
        return False

    # Avoid converting an untrusted, enormous timestamp to float.
    if abs(current_time - timestamp_value) > tolerance_seconds:
        return False

    message = f"{timestamp}.{delivery_id}.".encode("ascii") + body
    digest = hmac.new(secret_bytes, message, hashlib.sha256).hexdigest()
    expected = "v1=" + digest
    return hmac.compare_digest(expected, signature)
