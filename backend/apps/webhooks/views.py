from rest_framework import viewsets
from rest_framework.exceptions import ValidationError

from apps.core.authentication import (
    GatekeeperUserAuthentication,
    HasClientAccess,
    HasClientWriteAccess,
    IntegrationCredentialAuthentication,
)

from .models import WebhookEndpoint
from .serializers import WebhookEndpointSerializer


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

    def perform_create(self, serializer):
        serializer.save(client=self.request.auth.client)
