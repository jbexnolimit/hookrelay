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

from apps.core.models import Client, IntegrationCredential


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


def check_gatekeeper_permission(token, permission, expected_user_id):
    """Return whether Gatekeeper grants a permission; fail closed on errors."""
    base_url = getattr(settings, "GATEKEEPER_URL", "").rstrip("/")
    if not base_url:
        raise GatekeeperUnavailable()

    body = json.dumps({"permission": permission}).encode("utf-8")
    req = Request(
        f"{base_url}/api/auth/authorize",
        data=body,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urlopen(req, timeout=2) as response:
            status_code = response.status
            payload = response.read(65536)
    except HTTPError as exc:
        if exc.code == 401:
            raise AuthenticationFailed(
                "Invalid or expired user token."
            ) from None
        if exc.code == 403:
            return False
        raise GatekeeperUnavailable() from None
    except (URLError, TimeoutError, OSError):
        raise GatekeeperUnavailable() from None

    if status_code == 401:
        raise AuthenticationFailed("Invalid or expired user token.")
    if status_code == 403:
        return False
    if status_code != 200:
        raise GatekeeperUnavailable()

    try:
        result = json.loads(payload)
    except (ValueError, TypeError, UnicodeDecodeError):
        raise GatekeeperUnavailable() from None

    if not isinstance(result, dict):
        raise GatekeeperUnavailable()

    # Bind the grant to both the requested permission and authenticated user.
    try:
        response_user_id = uuid.UUID(str(result["user_id"]))
        authenticated_user_id = uuid.UUID(str(expected_user_id))
    except (ValueError, TypeError, KeyError, AttributeError):
        raise GatekeeperUnavailable() from None

    if (
        result.get("permission") != permission
        or response_user_id != authenticated_user_id
    ):
        raise GatekeeperUnavailable()

    if result.get("allowed") is True:
        return True
    if result.get("allowed") is False:
        return False

    raise GatekeeperUnavailable()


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


@dataclass(frozen=True)
class PlatformTenantAccess:
    """Read-only platform-admin context for a selected active tenant."""

    client: Client

    @property
    def client_id(self):
        return self.client.pk


class GatekeeperUserAuthentication(BaseAuthentication):
    """Authenticate a Gatekeeper user and resolve their client membership."""

    timeout_seconds = 2
    keyword = b"bearer"

    def _authenticate_identity(self, request):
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
            raise AuthenticationFailed("Invalid bearer token.") from None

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
            if not isinstance(identity, dict):
                raise ValueError("Invalid identity response.")
            user_id = uuid.UUID(str(identity["id"]))
            email = str(identity["email"])
            active = identity["is_active"]
        except (ValueError, TypeError, KeyError, UnicodeDecodeError):
            raise GatekeeperUnavailable() from None

        if active is not True:
            raise AuthenticationFailed("User account is inactive.")

        return GatekeeperUser(id=user_id, email=email), token

    def authenticate(self, request):
        result = self._authenticate_identity(request)
        if result is None:
            return None

        user, _token = result
        from apps.core.models import ClientMembership

        memberships = ClientMembership.objects.filter(
            gatekeeper_user_id=user.id,
            is_active=True,
            client__is_active=True,
        ).select_related("client")

        selected_client = request.headers.get("X-HookRelay-Client")
        if selected_client is not None:
            try:
                selected_client_id = uuid.UUID(selected_client)
            except (ValueError, TypeError, AttributeError):
                raise PermissionDenied(
                    "Invalid HookRelay client selection."
                ) from None

            try:
                membership = memberships.get(client_id=selected_client_id)
            except ClientMembership.DoesNotExist:
                # Membership remains the normal access path. A platform admin
                # may inspect another active tenant, but only after Gatekeeper
                # validates the reserved permission against this identity.
                if not check_gatekeeper_permission(
                    _token,
                    "hookrelay.platform_admin",
                    user.id,
                ):
                    raise PermissionDenied(
                        "You do not have an active membership for the selected client."
                    ) from None

                try:
                    client = Client.objects.get(
                        pk=selected_client_id,
                        is_active=True,
                    )
                except Client.DoesNotExist:
                    raise PermissionDenied(
                        "The selected HookRelay client is unavailable."
                    ) from None

                return user, PlatformTenantAccess(client=client)

            return user, membership

        active_memberships = list(memberships[:2])
        if not active_memberships:
            raise PermissionDenied(
                "No active HookRelay client membership is assigned to this user."
            )
        if len(active_memberships) > 1:
            raise PermissionDenied(
                "Select a HookRelay client using the X-HookRelay-Client header."
            )

        return user, active_memberships[0]

    def authenticate_header(self, request):
        return "Bearer"


class GatekeeperIdentityAuthentication(GatekeeperUserAuthentication):
    """Authenticate a Gatekeeper identity without resolving a tenant."""

    def authenticate(self, request):
        return self._authenticate_identity(request)


class GatekeeperPlatformAdminAuthentication(GatekeeperUserAuthentication):
    """Authenticate a Gatekeeper identity without requiring client membership."""

    def authenticate(self, request):
        result = self._authenticate_identity(request)
        if result is None:
            return None
        user, token = result
        return user, token


class HasPlatformAdminAccess(BasePermission):
    """Require Gatekeeper's reserved platform-admin permission."""

    message = "Platform administrator permission is required."

    def has_permission(self, request, view):
        if not isinstance(request.user, GatekeeperUser):
            return False
        if not isinstance(request.auth, str):
            return False

        return check_gatekeeper_permission(
            request.auth,
            "hookrelay.platform_admin",
            request.user.id,
        )


class HasClientAccess(BasePermission):
    """Allow active memberships, platform read contexts, and credentials."""

    def has_permission(self, request, view):
        auth = request.auth

        if isinstance(auth, IntegrationCredential):
            return auth.is_active and auth.client.is_active

        from apps.core.models import ClientMembership

        if isinstance(auth, PlatformTenantAccess):
            return auth.client.is_active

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
