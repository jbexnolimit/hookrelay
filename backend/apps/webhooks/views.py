from django.db import transaction
from rest_framework import status, viewsets
from rest_framework.decorators import action
from rest_framework.exceptions import ValidationError
from rest_framework.response import Response

from apps.core.authentication import (
    GatekeeperUserAuthentication,
    HasClientAccess,
    HasClientWriteAccess,
    IntegrationCredentialAuthentication,
)

from .models import WebhookEndpoint
from .serializers import WebhookEndpointSerializer
from .signing import encrypt_signing_secret, generate_signing_secret


class WebhookEndpointViewSet(viewsets.ModelViewSet):
    """Tenant-scoped CRUD for webhook endpoint configuration."""

    serializer_class = WebhookEndpointSerializer
    authentication_classes = [
        GatekeeperUserAuthentication,
        IntegrationCredentialAuthentication,
    ]
    permission_classes = [HasClientWriteAccess]

    def get_queryset(self):
        queryset = WebhookEndpoint.objects.filter(
            client=self.request.auth.client
        )

        active_param = self.request.query_params.get("is_active")
        if active_param is not None:
            normalized = active_param.lower()
            if normalized not in {"true", "false"}:
                raise ValidationError({"is_active": "Use true or false."})
            queryset = queryset.filter(is_active=(normalized == "true"))

        event_type = self.request.query_params.get("event_type")
        if event_type:
            queryset = queryset.filter(event_types__contains=[event_type])

        return queryset

    def create(self, request, *args, **kwargs):
        serializer = self.get_serializer(data=request.data)
        serializer.is_valid(raise_exception=True)

        signing_secret = generate_signing_secret()
        endpoint = serializer.save(
            client=request.auth.client,
            signing_secret_encrypted=encrypt_signing_secret(signing_secret),
        )

        headers = self.get_success_headers(serializer.data)
        response_data = dict(self.get_serializer(endpoint).data)
        response_data["signing_secret"] = signing_secret
        return Response(
            response_data,
            status=status.HTTP_201_CREATED,
            headers=headers,
        )

    @action(detail=True, methods=["post"], url_path="rotate-signing-secret")
    def rotate_signing_secret(self, request, pk=None):
        """Replace an endpoint secret; return the new value only once."""
        endpoint = self.get_object()
        signing_secret = generate_signing_secret()

        with transaction.atomic():
            endpoint = WebhookEndpoint.objects.select_for_update().get(
                pk=endpoint.pk,
                client=request.auth.client,
            )
            endpoint.signing_secret_encrypted = encrypt_signing_secret(signing_secret)
            endpoint.save(update_fields=["signing_secret_encrypted", "updated_at"])

        return Response(
            {
                "id": endpoint.pk,
                "signing_secret": signing_secret,
                "message": (
                    "Signing secret rotated. Update the receiver immediately; "
                    "the previous secret is no longer valid."
                ),
            },
            status=status.HTTP_200_OK,
        )
