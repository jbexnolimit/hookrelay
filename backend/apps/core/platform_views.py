import json
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID

from django.conf import settings
from django.core.exceptions import ValidationError as DjangoValidationError
from django.core.validators import validate_email, validate_slug
from django.db import IntegrityError, transaction
from django.shortcuts import get_object_or_404
from django.utils import timezone
from rest_framework import status
from rest_framework.exceptions import ValidationError
from rest_framework.response import Response
from rest_framework.views import APIView

from apps.core.authentication import (
    GatekeeperPlatformAdminAuthentication,
    GatekeeperUnavailable,
    HasPlatformAdminAccess,
)
from apps.core.credentials import issue_integration_credential
from apps.core.models import Client, ClientMembership, IntegrationCredential


class PlatformAdminAPIView(APIView):
    authentication_classes = [GatekeeperPlatformAdminAuthentication]
    permission_classes = [HasPlatformAdminAccess]


def require_object_data(request):
    if not isinstance(request.data, dict):
        raise ValidationError({"detail": "Expected a JSON object."})
    return request.data


def validate_client_no(value):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError({"client_no": "This field is required."})
    value = value.strip()
    if len(value) > 50:
        raise ValidationError({"client_no": "Must be at most 50 characters."})
    try:
        validate_slug(value)
    except DjangoValidationError:
        raise ValidationError({
            "client_no": "Use letters, numbers, hyphens, and underscores only."
        }) from None
    return value


def validate_client_name(value):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError({"name": "This field is required."})
    value = value.strip()
    if len(value) > 150:
        raise ValidationError({"name": "Must be at most 150 characters."})
    return value


def validate_client_email(value):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError({"email": "This field is required."})
    value = value.strip()
    if len(value) > 254:
        raise ValidationError({"email": "Must be at most 254 characters."})
    try:
        validate_email(value)
    except DjangoValidationError:
        raise ValidationError({"email": "Enter a valid email address."}) from None
    return value


def parse_uuid(value, field_name):
    try:
        return UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        raise ValidationError({field_name: "Must be a valid UUID."}) from None


def client_payload(client):
    return {
        "id": str(client.pk),
        "client_no": client.client_no,
        "name": client.name,
        "email": client.email,
        "is_active": client.is_active,
        "created_at": client.created_at,
        "updated_at": client.updated_at,
    }


def gatekeeper_user_email(token, user_id):
    base_url = getattr(settings, "GATEKEEPER_URL", "").rstrip("/")
    if not base_url or not isinstance(token, str):
        raise GatekeeperUnavailable()

    req = Request(
        f"{base_url}/api/auth/users/{user_id}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
        method="GET",
    )

    try:
        with urlopen(req, timeout=2) as response:
            if response.status != 200:
                raise GatekeeperUnavailable()
            payload = json.loads(response.read(65536))
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise GatekeeperUnavailable() from None
    except (URLError, TimeoutError, OSError, ValueError, TypeError):
        raise GatekeeperUnavailable() from None

    if (
        not isinstance(payload, dict)
        or payload.get("id") != str(user_id)
        or payload.get("is_active") is not True
        or not isinstance(payload.get("email"), str)
        or not payload["email"].strip()
    ):
        raise GatekeeperUnavailable()

    return payload["email"]


def membership_payload(membership, email=None):
    return {
        "id": membership.pk,
        "client_id": str(membership.client_id),
        "gatekeeper_user_id": str(membership.gatekeeper_user_id),
        "email": email,
        "role": membership.role,
        "is_active": membership.is_active,
        "created_at": membership.created_at,
        "updated_at": membership.updated_at,
    }


def credential_payload(credential):
    return {
        "id": str(credential.pk),
        "client_id": str(credential.client_id),
        "name": credential.name,
        "key_prefix": credential.key_prefix,
        "is_active": credential.is_active,
        "created_at": credential.created_at,
        "last_used_at": credential.last_used_at,
        "revoked_at": credential.revoked_at,
    }


def get_client_or_404(client_id):
    return get_object_or_404(Client, pk=client_id)


class PlatformClientListCreateView(PlatformAdminAPIView):
    def get(self, request):
        clients = Client.objects.all()
        return Response([client_payload(client) for client in clients])

    def post(self, request):
        data = require_object_data(request)
        allowed = {"client_no", "name", "email"}
        unknown = set(data) - allowed
        if unknown:
            raise ValidationError({
                key: "Unknown field." for key in sorted(unknown)
            })

        client_no = validate_client_no(data.get("client_no"))
        name = validate_client_name(data.get("name"))
        email = validate_client_email(data.get("email"))

        try:
            with transaction.atomic():
                client = Client.objects.create(
                    client_no=client_no,
                    name=name,
                    email=email,
                )
        except IntegrityError:
            raise ValidationError({
                "client_no": "A client with this client number may already exist."
            }) from None

        return Response(
            client_payload(client),
            status=status.HTTP_201_CREATED,
        )


class PlatformClientDetailView(PlatformAdminAPIView):
    def get(self, request, client_id):
        return Response(client_payload(get_client_or_404(client_id)))

    def patch(self, request, client_id):
        client = get_client_or_404(client_id)
        data = require_object_data(request)
        allowed = {"name", "email", "is_active"}
        unknown = set(data) - allowed
        if unknown:
            raise ValidationError({
                key: "Unknown or immutable field." for key in sorted(unknown)
            })
        if not data:
            raise ValidationError({"detail": "Provide at least one field."})

        if "name" in data:
            client.name = validate_client_name(data["name"])

        if "email" in data:
            client.email = validate_client_email(data["email"])

        if "is_active" in data:
            if not isinstance(data["is_active"], bool):
                raise ValidationError({"is_active": "Must be a boolean."})
            client.is_active = data["is_active"]

        client.save()
        return Response(client_payload(client))


class PlatformMembershipListCreateView(PlatformAdminAPIView):
    def get(self, request, client_id):
        client = get_client_or_404(client_id)
        memberships = ClientMembership.objects.filter(client=client)
        return Response([
            membership_payload(
                membership,
                gatekeeper_user_email(
                    request.auth,
                    membership.gatekeeper_user_id,
                ),
            )
            for membership in memberships
        ])

    def post(self, request, client_id):
        client = get_client_or_404(client_id)
        if not client.is_active:
            raise ValidationError({
                "client": "Cannot add memberships to an inactive client."
            })

        data = require_object_data(request)
        allowed = {"gatekeeper_user_id", "role"}
        unknown = set(data) - allowed
        if unknown:
            raise ValidationError({
                key: "Unknown field." for key in sorted(unknown)
            })

        if "gatekeeper_user_id" not in data:
            raise ValidationError({
                "gatekeeper_user_id": "This field is required."
            })
        user_id = parse_uuid(data["gatekeeper_user_id"], "gatekeeper_user_id")
        role = data.get("role", ClientMembership.Role.VIEWER)
        if role not in ClientMembership.Role.values:
            raise ValidationError({"role": "Unsupported membership role."})

        try:
            with transaction.atomic():
                membership = ClientMembership.objects.create(
                    client=client,
                    gatekeeper_user_id=user_id,
                    role=role,
                )
        except IntegrityError:
            raise ValidationError({
                "gatekeeper_user_id": (
                    "This Gatekeeper user already has a membership for this client."
                )
            }) from None

        return Response(
            membership_payload(membership),
            status=status.HTTP_201_CREATED,
        )


class PlatformMembershipDetailView(PlatformAdminAPIView):
    def patch(self, request, client_id, membership_id):
        client = get_client_or_404(client_id)
        membership = get_object_or_404(
            ClientMembership,
            pk=membership_id,
            client=client,
        )
        data = require_object_data(request)
        allowed = {"role", "is_active"}
        unknown = set(data) - allowed
        if unknown:
            raise ValidationError({
                key: "Unknown or immutable field." for key in sorted(unknown)
            })
        if not data:
            raise ValidationError({"detail": "Provide at least one field."})

        if "role" in data:
            if data["role"] not in ClientMembership.Role.values:
                raise ValidationError({"role": "Unsupported membership role."})
            membership.role = data["role"]

        if "is_active" in data:
            if not isinstance(data["is_active"], bool):
                raise ValidationError({"is_active": "Must be a boolean."})
            membership.is_active = data["is_active"]

        membership.save()
        return Response(membership_payload(membership))


class PlatformCredentialListCreateView(PlatformAdminAPIView):
    def get(self, request, client_id):
        client = get_client_or_404(client_id)
        credentials = IntegrationCredential.objects.filter(client=client)
        return Response([
            credential_payload(credential) for credential in credentials
        ])

    def post(self, request, client_id):
        client = get_client_or_404(client_id)
        if not client.is_active:
            raise ValidationError({
                "client": "Cannot issue credentials to an inactive client."
            })

        data = require_object_data(request)
        unknown = set(data) - {"name"}
        if unknown:
            raise ValidationError({
                key: "Unknown field." for key in sorted(unknown)
            })

        name = data.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValidationError({"name": "This field is required."})
        if len(name.strip()) > 100:
            raise ValidationError({"name": "Must be at most 100 characters."})

        credential, token = issue_integration_credential(client, name)
        result = credential_payload(credential)
        result["token"] = token
        result["token_notice"] = (
            "Store securely. Authorized workspace administrators can reveal active credentials."
        )
        return Response(result, status=status.HTTP_201_CREATED)


class PlatformCredentialRevokeView(PlatformAdminAPIView):
    def post(self, request, client_id, credential_id):
        client = get_client_or_404(client_id)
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
