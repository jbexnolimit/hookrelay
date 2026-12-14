import hashlib
import secrets

from apps.core.models import Client, IntegrationCredential


def issue_integration_credential(client: Client, name: str):
    """Create a client credential and return (record, one-time plaintext token)."""
    if not name or not name.strip():
        raise ValueError("Credential name cannot be empty.")

    token = f"hr_live_{secrets.token_urlsafe(32)}"
    secret_hash = hashlib.sha256(token.encode("ascii")).hexdigest()

    credential = IntegrationCredential.objects.create(
        client=client,
        name=name.strip(),
        key_prefix=token[:12],
        secret_hash=secret_hash,
    )

    return credential, token
