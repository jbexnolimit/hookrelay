import hashlib

from django.contrib.auth.models import AnonymousUser
from rest_framework.authentication import (
    BaseAuthentication,
    get_authorization_header,
)
from rest_framework.exceptions import AuthenticationFailed

from apps.core.models import IntegrationCredential


class IntegrationCredentialAuthentication(BaseAuthentication):
    """
    Authenticate client-owned machine credentials.

    Expected header:
        Authorization: Bearer hr_live_<secret>
    """

    keyword = b"bearer"
    token_prefix = "hr_live_"

    def authenticate(self, request):
        auth = get_authorization_header(request).split()

        if not auth:
            return None

        if auth[0].lower() != self.keyword:
            return None

        if len(auth) != 2:
            raise AuthenticationFailed("Invalid authorization header.")

        try:
            token = auth[1].decode("ascii")
        except UnicodeDecodeError:
            raise AuthenticationFailed("Invalid integration credential.")

        if not token.startswith(self.token_prefix):
            raise AuthenticationFailed("Invalid integration credential.")

        key_prefix = token[:12]
        secret_hash = hashlib.sha256(token.encode("ascii")).hexdigest()

        try:
            credential = IntegrationCredential.objects.select_related(
                "client"
            ).get(
                key_prefix=key_prefix,
                secret_hash=secret_hash,
                is_active=True,
                revoked_at__isnull=True,
                client__is_active=True,
            )
        except IntegrationCredential.DoesNotExist:
            raise AuthenticationFailed("Invalid or revoked integration credential.")

        # The credential is request.auth; its client is the trusted tenant.
        # The credential is not a Gatekeeper human-user identity.
        return AnonymousUser(), credential

    def authenticate_header(self, request):
        return "Bearer"


from rest_framework.permissions import BasePermission


class HasIntegrationCredential(BasePermission):
    """Allow requests authenticated with a client integration credential."""

    def has_permission(self, request, view):
        return isinstance(request.auth, IntegrationCredential)
