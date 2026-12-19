import uuid

from django.db import connection
from django.db.utils import DatabaseError
from django.utils import timezone
from rest_framework import status
from rest_framework.permissions import AllowAny
from rest_framework.response import Response
from rest_framework.views import APIView

from apps.core.models import WorkerInstance
from apps.deliveries.permissions import WorkerSecretPermission


class HealthCheckView(APIView):
    permission_classes = [AllowAny]

    def get(self, request):
        try:
            connection.ensure_connection()
        except DatabaseError:
            return Response(
                {"status": "unhealthy", "database": "unavailable"},
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        return Response({"status": "ok", "database": "connected"})


class WorkerInstanceHeartbeatView(APIView):
    """Record liveness for an authenticated worker process."""

    authentication_classes = []
    permission_classes = [WorkerSecretPermission]

    def post(self, request):
        try:
            instance_id = uuid.UUID(str(request.data.get("instance_id", "")))
        except (ValueError, TypeError, AttributeError):
            return Response(
                {"detail": "A valid instance_id UUID is required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        now = timezone.now()
        WorkerInstance.objects.update_or_create(
            instance_id=instance_id,
            defaults={"last_seen_at": now},
        )
        return Response({
            "status": "ok",
            "instance_id": str(instance_id),
            "last_seen_at": now,
        })
