import hashlib
import secrets

from cryptography.fernet import Fernet
from django.conf import settings
from django.core.exceptions import ImproperlyConfigured

from apps.core.models import Client, IntegrationCredential


def _credential_fernet():
    key = settings.HOOKRELAY_CREDENTIAL_ENCRYPTION_KEY
    if not key:
        raise ImproperlyConfigured(
            "HOOKRELAY_CREDENTIAL_ENCRYPTION_KEY must be configured to issue or reveal credentials."
        )
    try:
        return Fernet(key.encode("ascii"))
    except (ValueError, UnicodeEncodeError) as exc:
        raise ImproperlyConfigured(
            "HOOKRELAY_CREDENTIAL_ENCRYPTION_KEY is not a valid Fernet key."
        ) from exc


def issue_integration_credential(client: Client, name: str):
    """Create a client credential and return (record, one-time plaintext token)."""
    if not name or not name.strip():
        raise ValueError("Credential name cannot be empty.")

    token = f"hr_live_{secrets.token_urlsafe(32)}"
    secret_hash = hashlib.sha256(token.encode("ascii")).hexdigest()
    encrypted_token = _credential_fernet().encrypt(token.encode("ascii")).decode("ascii")

    credential = IntegrationCredential.objects.create(
        client=client,
        name=name.strip(),
        key_prefix=token[:12],
        secret_hash=secret_hash,
        encrypted_token=encrypted_token,
    )

    return credential, token
