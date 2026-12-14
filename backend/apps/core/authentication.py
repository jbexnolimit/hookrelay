import hashlib
import json
import uuid
from dataclasses import dataclass
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from django.conf import settings

from django.contrib.auth.models import AnonymousUser
from rest_framework.authentication import (
    BaseAuthentication,
    get_authorization_header,
)
from rest_framework.exceptions import (
    APIException,
    AuthenticationFailed,
    PermissionDenied,
)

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

class GatekeeperUnavailable(APIException):
    status_code = 503
    default_detail = "User authentication service is unavailable."
    default_code = "gatekeeper_unavailable"


@dataclass(frozen=True)
class GatekeeperUser:
    id: uuid.UUID
    email: str

    @property
    def is_authenticated(self):
        return True

    @property
    def is_anonymous(self):
        return False

    def __str__(self):
        return self.email


class GatekeeperUserAuthentication(BaseAuthentication):
    """Validate human bearer tokens through Gatekeeper's /api/auth/me."""

    timeout_seconds = 2
    keyword = b"bearer"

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
            raise AuthenticationFailed("Invalid bearer token.")

        # Leave machine credentials to IntegrationCredentialAuthentication.
        if token.startswith(IntegrationCredentialAuthentication.token_prefix):
            return None

        base_url = getattr(settings, "GATEKEEPER_URL", "").rstrip("/")
        if not base_url:
            raise GatekeeperUnavailable()

        req = Request(
            f"{base_url}/api/auth/me",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            },
            method="GET",
        )

        try:
            with urlopen(req, timeout=self.timeout_seconds) as response:
                status_code = response.status
                payload = response.read(65536)
        except HTTPError as exc:
            if exc.code in (401, 403):
                raise AuthenticationFailed(
                    "Invalid or expired user token."
                ) from None
            raise GatekeeperUnavailable() from None
        except (URLError, TimeoutError, OSError):
            raise GatekeeperUnavailable() from None

        if status_code in (401, 403):
            raise AuthenticationFailed("Invalid or expired user token.")
        if status_code != 200:
            raise GatekeeperUnavailable()

        try:
            identity = json.loads(payload)
            user_id = uuid.UUID(str(identity["id"]))
            email = str(identity["email"])
            active = identity["is_active"]
        except (ValueError, TypeError, KeyError, UnicodeDecodeError):
            raise GatekeeperUnavailable() from None

        if active is not True:
            raise AuthenticationFailed("User account is inactive.")

        from apps.core.models import ClientMembership

        try:
            membership = (
                ClientMembership.objects.select_related("client")
                .get(
                    gatekeeper_user_id=user_id,
                    is_active=True,
                    client__is_active=True,
                )
            )
        except ClientMembership.DoesNotExist:
            raise PermissionDenied(
                "No active HookRelay client membership is assigned to this user."
            )

        return GatekeeperUser(id=user_id, email=email), membership

    def authenticate_header(self, request):
        return "Bearer"


class HasClientAccess(BasePermission):
    """Allow active memberships and existing active integration credentials."""

    def has_permission(self, request, view):
        auth = request.auth

        if isinstance(auth, IntegrationCredential):
            return auth.is_active and auth.client.is_active

        from apps.core.models import ClientMembership

        return (
            isinstance(auth, ClientMembership)
            and auth.is_active
            and auth.client.is_active
        )


class HasClientWriteAccess(HasClientAccess):
    """Allow tenant reads to all roles and writes to operators/admins."""

    message = "Your HookRelay role does not permit this operation."

    def has_permission(self, request, view):
        if not super().has_permission(request, view):
            return False

        from rest_framework.permissions import SAFE_METHODS
        from apps.core.models import ClientMembership

        if request.method in SAFE_METHODS:
            return True

        if isinstance(request.auth, IntegrationCredential):
            return True

        return (
            isinstance(request.auth, ClientMembership)
            and request.auth.role in {
                ClientMembership.Role.ADMIN,
                ClientMembership.Role.OPERATOR,
            }
        )
