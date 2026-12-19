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
        defaults = {"last_seen_at": now}
        if "kafka_status" in request.data:
            kafka_status = request.data.get("kafka_status")
            if not isinstance(kafka_status, str) or kafka_status not in (
                "healthy", "unavailable", "unknown"
            ):
                return Response(
                    {"detail": "Invalid kafka_status."},
                    status=status.HTTP_400_BAD_REQUEST,
                )

            consumer_lag = request.data.get("consumer_lag")
            assigned_partitions = request.data.get("assigned_partitions")
            if kafka_status == "healthy":
                if (
                    isinstance(consumer_lag, bool)
                    or not isinstance(consumer_lag, int)
                    or consumer_lag < 0
                    or isinstance(assigned_partitions, bool)
                    or not isinstance(assigned_partitions, int)
                    or assigned_partitions < 1
                ):
                    return Response(
                        {"detail": "Invalid healthy Kafka telemetry."},
                        status=status.HTTP_400_BAD_REQUEST,
                    )
            else:
                consumer_lag = None
                assigned_partitions = None

            defaults.update({
                "kafka_status": kafka_status,
                "consumer_lag": consumer_lag,
                "assigned_partitions": assigned_partitions,
                "kafka_metrics_at": now,
            })

        WorkerInstance.objects.update_or_create(
            instance_id=instance_id,
            defaults=defaults,
        )
        return Response({
            "status": "ok",
            "instance_id": str(instance_id),
            "last_seen_at": now,
        })
