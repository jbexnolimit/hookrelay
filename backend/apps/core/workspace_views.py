import logging

from cryptography.fernet import InvalidToken
from django.db import IntegrityError, transaction
from django.http import HttpResponse
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import status
from rest_framework.exceptions import PermissionDenied, ValidationError
from rest_framework.authentication import get_authorization_header
from rest_framework.response import Response
from rest_framework.views import APIView

from apps.core.authentication import (
    GatekeeperUser,
    GatekeeperUserAuthentication,
    PlatformTenantAccess,
    check_gatekeeper_permission,
)
from apps.core.credentials import _credential_fernet, issue_integration_credential
from apps.core.models import Client, ClientMembership, IntegrationCredential
logger = logging.getLogger(__name__)


from apps.core.platform_views import (
    credential_payload,
    membership_payload,
    parse_uuid,
    require_object_data,
)


class WorkspaceAdminAPIView(APIView):
    """Require an active admin membership in the URL's exact workspace."""

    authentication_classes = [GatekeeperUserAuthentication]

    def initial(self, request, *args, **kwargs):
        super().initial(request, *args, **kwargs)

        membership = request.auth
        client_id = kwargs.get("client_id")

        if (
            not isinstance(membership, ClientMembership)
            or not membership.is_active
            or not membership.client.is_active
            or str(membership.client_id) != str(client_id)
            or membership.role != ClientMembership.Role.ADMIN
        ):
            raise PermissionDenied(
                "An active admin membership in this workspace is required."
            )


class WorkspaceCredentialAPIView(APIView):
    """Allow workspace admins or verified platform admins to manage credentials."""

    authentication_classes = [GatekeeperUserAuthentication]

    def initial(self, request, *args, **kwargs):
        super().initial(request, *args, **kwargs)

        client_id = kwargs.get("client_id")
        auth = request.auth

        # Ordinary workspace admins can manage credentials only in their
        # own active workspace.
        if (
            isinstance(auth, ClientMembership)
            and auth.is_active
            and auth.client.is_active
            and str(auth.client_id) == str(client_id)
            and auth.role == ClientMembership.Role.ADMIN
        ):
            return

        # Authentication creates this context only after Gatekeeper has
        # verified platform-admin permission for the authenticated identity.
        if (
            isinstance(auth, PlatformTenantAccess)
            and auth.client.is_active
            and str(auth.client_id) == str(client_id)
        ):
            return

        # A platform admin may also have a regular membership (including
        # operator/viewer). Verify the permission independently in that case.
        if not isinstance(request.user, GatekeeperUser):
            raise PermissionDenied(
                "Workspace admin or platform admin permission is required."
            )

        header = get_authorization_header(request).split()
        if len(header) != 2 or header[0].lower() != b"bearer":
            raise PermissionDenied(
                "Workspace admin or platform admin permission is required."
            )

        try:
            token = header[1].decode("ascii")
        except UnicodeDecodeError:
            raise PermissionDenied(
                "Workspace admin or platform admin permission is required."
            ) from None

        if not check_gatekeeper_permission(
            token,
            "hookrelay.platform_admin",
            request.user.id,
        ):
            raise PermissionDenied(
                "Workspace admin or platform admin permission is required."
            )


def get_workspace_or_404(client_id):
    return get_object_or_404(Client, pk=client_id, is_active=True)


class WorkspaceMembershipListCreateView(WorkspaceAdminAPIView):
    def get(self, request, client_id):
        client = get_workspace_or_404(client_id)
        memberships = (
            ClientMembership.objects
            .filter(client=client)
            .order_by("gatekeeper_user_id")
        )
        return Response([
            membership_payload(membership)
            for membership in memberships
        ])

    def post(self, request, client_id):
        client = get_workspace_or_404(client_id)
        data = require_object_data(request)
        unknown = set(data) - {"gatekeeper_user_id", "role"}
        if unknown:
            raise ValidationError({
                key: "Unknown field." for key in sorted(unknown)
            })

        if "gatekeeper_user_id" not in data:
            raise ValidationError({
                "gatekeeper_user_id": "This field is required."
            })

        user_id = parse_uuid(
            data["gatekeeper_user_id"], "gatekeeper_user_id"
        )
        role = data.get("role", ClientMembership.Role.VIEWER)
        if role not in ClientMembership.Role.values:
            raise ValidationError({"role": "Unsupported membership role."})

        # Enforce one active workspace per Gatekeeper identity.
        # Inactive historical memberships may remain.
        with transaction.atomic():
            active_elsewhere = ClientMembership.objects.filter(
                gatekeeper_user_id=user_id,
                is_active=True,
                client__is_active=True,
            ).exclude(client=client).exists()

            if active_elsewhere:
                raise ValidationError({
                    "gatekeeper_user_id": (
                        "This identity already has an active workspace. "
                        "Revoke its existing access before granting another."
                    )
                })

            existing = ClientMembership.objects.filter(
                client=client,
                gatekeeper_user_id=user_id,
            ).first()

            if existing and existing.is_active:
                raise ValidationError({
                    "gatekeeper_user_id": (
                        "This identity already has active access to this workspace."
                    )
                })

            try:
                if existing:
                    existing.role = role
                    existing.is_active = True
                    existing.save(update_fields=[
                        "role", "is_active", "updated_at"
                    ])
                    membership = existing
                else:
                    membership = ClientMembership.objects.create(
                        client=client,
                        gatekeeper_user_id=user_id,
                        role=role,
                    )
            except IntegrityError:
                raise ValidationError({
                    "gatekeeper_user_id": (
                        "A membership for this identity and workspace already exists."
                    )
                }) from None

        return Response(
            membership_payload(membership),
            status=status.HTTP_201_CREATED,
        )


class WorkspaceMembershipDetailView(WorkspaceAdminAPIView):
    def patch(self, request, client_id, membership_id):
        client = get_workspace_or_404(client_id)
        membership = get_object_or_404(
            ClientMembership,
            pk=membership_id,
            client=client,
        )
        data = require_object_data(request)
        unknown = set(data) - {"role", "is_active"}
        if unknown:
            raise ValidationError({
                key: "Unknown or immutable field." for key in sorted(unknown)
            })
        if not data:
            raise ValidationError({"detail": "Provide at least one field."})

        new_role = data.get("role", membership.role)
        new_active = data.get("is_active", membership.is_active)

        if new_role not in ClientMembership.Role.values:
            raise ValidationError({"role": "Unsupported membership role."})
        if not isinstance(new_active, bool):
            raise ValidationError({"is_active": "Must be a boolean."})

        removes_admin = (
            membership.is_active
            and membership.role == ClientMembership.Role.ADMIN
            and (
                not new_active
                or new_role != ClientMembership.Role.ADMIN
            )
        )
        if removes_admin:
            active_admins = ClientMembership.objects.filter(
                client=client,
                is_active=True,
                role=ClientMembership.Role.ADMIN,
            ).count()
            if active_admins <= 1:
                raise ValidationError({
                    "detail": "The last active workspace admin cannot be removed or demoted."
                })

        membership.role = new_role
        membership.is_active = new_active
        membership.save(update_fields=[
            "role", "is_active", "updated_at"
        ])
        return Response(membership_payload(membership))


class WorkspaceCredentialListCreateView(WorkspaceCredentialAPIView):
    def get(self, request, client_id):
        client = get_workspace_or_404(client_id)
        credentials = IntegrationCredential.objects.filter(client=client)
        # credential_payload deliberately excludes the token and secret hash.
        return Response([
            credential_payload(credential)
            for credential in credentials
        ])

    def post(self, request, client_id):
        client = get_workspace_or_404(client_id)
        data = require_object_data(request)
        unknown = set(data) - {"name"}
        if unknown:
            raise ValidationError({
                key: "Unknown field." for key in sorted(unknown)
            })

        name = data.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValidationError({"name": "This field is required."})
        name = name.strip()
        if len(name) > 100:
            raise ValidationError({"name": "Must be at most 100 characters."})

        credential, token = issue_integration_credential(client, name)
        result = credential_payload(credential)
        result["token"] = token
        result["token_notice"] = (
            "Store securely. Authorized workspace or platform administrators can reveal active credentials."
        )
        response = Response(result, status=status.HTTP_201_CREATED)
        response["Cache-Control"] = "no-store, private"
        response["Pragma"] = "no-cache"
        return response


class WorkspaceCredentialRevokeView(WorkspaceCredentialAPIView):
    def post(self, request, client_id, credential_id):
        client = get_workspace_or_404(client_id)
        credential = get_object_or_404(
            IntegrationCredential,
            pk=credential_id,
            client=client,
        )

        if credential.is_active or credential.revoked_at is None:
            credential.is_active = False
            credential.revoked_at = timezone.now()
            credential.save(update_fields=["is_active", "revoked_at"])

        return Response(credential_payload(credential))


class WorkspaceCredentialTokenView(WorkspaceCredentialAPIView):
    """Reveal an active credential to an active admin of its own workspace."""

    def get(self, request, client_id, credential_id):
        client = get_workspace_or_404(client_id)
        credential = get_object_or_404(
            IntegrationCredential,
            pk=credential_id,
            client=client,
            is_active=True,
            revoked_at__isnull=True,
        )
        if not credential.encrypted_token:
            return Response(
                {"detail": "This legacy credential cannot be revealed. Rotate it to create a retrievable key."},
                status=status.HTTP_409_CONFLICT,
            )

        try:
            token = _credential_fernet().decrypt(
                credential.encrypted_token.encode("ascii")
            ).decode("ascii")
        except (InvalidToken, UnicodeEncodeError, UnicodeDecodeError):
            return Response(
                {"detail": "Credential token could not be decrypted. Contact an administrator."},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        logger.info(
            "Workspace credential token revealed",
            extra={
                "client_id": str(client.pk),
                "credential_id": str(credential.pk),
                "gatekeeper_user_id": str(request.user.id),
            },
        )
        response = Response({"token": token})
        response["Cache-Control"] = "no-store, private"
        response["Pragma"] = "no-cache"
        response["Vary"] = "Authorization, Cookie"
        return response


class WorkspaceCredentialRotateView(WorkspaceCredentialAPIView):
    """Replace exactly one selected active credential and revoke the old key."""

    def post(self, request, client_id, credential_id):
        client = get_workspace_or_404(client_id)
        with transaction.atomic():
            credential = get_object_or_404(
                IntegrationCredential.objects.select_for_update(),
                pk=credential_id,
                client=client,
                is_active=True,
                revoked_at__isnull=True,
            )
            replacement, token = issue_integration_credential(
                client, credential.name
            )
            credential.is_active = False
            credential.revoked_at = timezone.now()
            credential.save(update_fields=["is_active", "revoked_at"])

        result = credential_payload(replacement)
        result["token"] = token
        result["token_notice"] = (
            "The selected previous key has been revoked. Configure this replacement immediately."
        )
        response = Response(result, status=status.HTTP_201_CREATED)
        response["Cache-Control"] = "no-store, private"
        response["Pragma"] = "no-cache"
        return response
