from django.db import transaction
from django.db.models import Count, Q
from rest_framework import status, viewsets
from rest_framework.decorators import action
from rest_framework.exceptions import ValidationError
from rest_framework.response import Response

from apps.core.authentication import (
    GatekeeperUserAuthentication,
    HasClientAccess,
    HasClientWriteAccess,
    IntegrationCredentialAuthentication,
    PlatformTenantAccess,
)

from apps.deliveries.models import Delivery

from .models import WebhookEndpoint
from .serializers import WebhookEndpointSerializer
from .signing import encrypt_signing_secret, generate_signing_secret


class HasWebhookEndpointWriteAccess(HasClientWriteAccess):
    """Allow verified platform admins to delete endpoints in active tenants."""

    def has_permission(self, request, view):
        if (
            request.method == "DELETE"
            and isinstance(request.auth, PlatformTenantAccess)
        ):
            return HasClientAccess.has_permission(self, request, view)
        return super().has_permission(request, view)


class WebhookEndpointViewSet(viewsets.ModelViewSet):
    """Tenant-scoped CRUD for webhook endpoint configuration."""

    serializer_class = WebhookEndpointSerializer
    authentication_classes = [
        GatekeeperUserAuthentication,
        IntegrationCredentialAuthentication,
    ]
    permission_classes = [HasClientWriteAccess]

    def get_permissions(self):
        action_name = getattr(self, "action", None)
        if action_name == "delivery_counts":
            return [HasClientAccess()]
        if action_name == "destroy":
            return [HasWebhookEndpointWriteAccess()]
        return super().get_permissions()

    @action(detail=False, methods=["get"], url_path="delivery-counts")
    def delivery_counts(self, request):
        """Return compact, tenant-scoped delivery counts grouped by endpoint."""
        client = request.auth.client
        rows = list(
            Delivery.objects.filter(
                event__client=client,
                endpoint__client=client,
            )
            .values("endpoint_id")
            .annotate(
                total=Count("id"),
                delivered=Count(
                    "id",
                    filter=Q(status=Delivery.Status.DELIVERED),
                ),
                failed=Count(
                    "id",
                    filter=Q(status=Delivery.Status.FAILED),
                ),
                in_progress=Count(
                    "id",
                    filter=Q(
                        status__in=[
                            Delivery.Status.QUEUED,
                            Delivery.Status.PROCESSING,
                        ]
                    ),
                ),
            )
            .order_by("endpoint_id")
        )
        return Response({
            "total_deliveries": sum(row["total"] for row in rows),
            "counts": rows,
        })

    def destroy(self, request, *args, **kwargs):
        # Enforce deletion safety server-side, even if a client bypasses
        # the dashboard's delivery-count safeguard.
        with transaction.atomic():
            endpoint = self.get_object()
            endpoint = WebhookEndpoint.objects.select_for_update().get(
                pk=endpoint.pk,
                client=request.auth.client,
            )
            if Delivery.objects.filter(endpoint=endpoint).exists():
                return Response(
                    {
                        "detail": (
                            "Cannot delete an endpoint that has delivery records."
                        )
                    },
                    status=status.HTTP_409_CONFLICT,
                )

            self.perform_destroy(endpoint)

        return Response(status=status.HTTP_204_NO_CONTENT)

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
