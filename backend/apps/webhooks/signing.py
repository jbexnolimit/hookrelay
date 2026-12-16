"""Encryption helpers for webhook endpoint signing secrets."""

import secrets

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
