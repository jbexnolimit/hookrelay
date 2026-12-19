from datetime import timedelta

from django.db.models import Avg, Count, Exists, Max, Min, OuterRef, Q, Sum
from django.utils import timezone
from rest_framework.response import Response

from apps.core.models import Client, WorkerInstance
from apps.core.platform_views import PlatformAdminAPIView
from apps.deliveries.models import Delivery, DeliveryAttempt, OutboxMessage
from apps.events.models import Event


class PlatformHealthView(PlatformAdminAPIView):
    """Read-only aggregate operational metrics for platform administrators."""

    def get(self, request):
        try:
            page = int(request.query_params.get("page", "1"))
            page_size = int(request.query_params.get("page_size", "25"))
        except (TypeError, ValueError):
            return Response(
                {"detail": "page and page_size must be integers."},
                status=400,
            )

        if page < 1 or page_size < 1:
            return Response(
                {"detail": "page and page_size must be positive integers."},
                status=400,
            )

        page_size = min(page_size, 100)

        now = timezone.now()
        window_start = now - timedelta(hours=24)
        stale_before = now - timedelta(minutes=5)

        deliveries = Delivery.objects.all()
        delivery_counts = deliveries.aggregate(
            total=Count("id"),
            queued=Count("id", filter=Q(status=Delivery.Status.QUEUED)),
            processing=Count("id", filter=Q(status=Delivery.Status.PROCESSING)),
            delivered=Count("id", filter=Q(status=Delivery.Status.DELIVERED)),
            failed=Count("id", filter=Q(status=Delivery.Status.FAILED)),
            oldest_queued_at=Min(
                "created_at", filter=Q(status=Delivery.Status.QUEUED)
            ),
        )

        terminal_count = (
            delivery_counts["delivered"] + delivery_counts["failed"]
        )
        terminal_success_rate = (
            round(delivery_counts["delivered"] * 100 / terminal_count, 2)
            if terminal_count
            else None
        )

        # A matching pending outbox message owns the current delivery claim.
        pending_for_claim = OutboxMessage.objects.filter(
            delivery_id=OuterRef("pk"),
            claim_token=OuterRef("claim_token"),
            status=OutboxMessage.Status.PENDING,
        )
        stale_processing = (
            deliveries.filter(status=Delivery.Status.PROCESSING)
            .filter(
                Q(worker_heartbeat_at__lt=stale_before)
                | Q(
                    worker_heartbeat_at__isnull=True,
                    updated_at__lt=stale_before,
                )
            )
            .annotate(has_pending_outbox=Exists(pending_for_claim))
            .filter(has_pending_outbox=False)
        )

        queued = deliveries.filter(status=Delivery.Status.QUEUED)
        queued_counts = queued.aggregate(
            due=Count("id", filter=Q(next_retry_at__lte=now)),
            scheduled=Count("id", filter=Q(next_retry_at__gt=now)),
            missing_retry_time=Count(
                "id", filter=Q(next_retry_at__isnull=True)
            ),
        )

        pending_outbox = OutboxMessage.objects.filter(
            status=OutboxMessage.Status.PENDING
        )
        outbox_counts = pending_outbox.aggregate(
            pending=Count("id"),
            due=Count("id", filter=Q(next_attempt_at__lte=now)),
            scheduled=Count("id", filter=Q(next_attempt_at__gt=now)),
            oldest_created_at=Min("created_at"),
        )

        # Attempts are counted by attempt time; this is not end-to-end
        # delivery latency and does not establish when a delivery failed.
        attempts = DeliveryAttempt.objects.filter(
            attempted_at__gte=window_start,
            attempted_at__lte=now,
        )
        attempt_metrics = attempts.aggregate(
            total=Count("id"),
            successful=Count(
                "id", filter=Q(result=DeliveryAttempt.Result.SUCCESS)
            ),
            failed=Count(
                "id", filter=Q(result=DeliveryAttempt.Result.FAILURE)
            ),
            average_response_time_ms=Avg(
                "response_time_ms",
                filter=Q(response_time_ms__isnull=False),
            ),
        )

        recent_delivery_counts = Delivery.objects.filter(
            created_at__gte=window_start,
            created_at__lte=now,
        ).aggregate(
            total=Count("id"),
            queued=Count("id", filter=Q(status=Delivery.Status.QUEUED)),
            processing=Count(
                "id", filter=Q(status=Delivery.Status.PROCESSING)
            ),
            delivered=Count(
                "id", filter=Q(status=Delivery.Status.DELIVERED)
            ),
            failed=Count("id", filter=Q(status=Delivery.Status.FAILED)),
        )

        workspace_counts = Client.objects.aggregate(
            total=Count("id"),
            active=Count("id", filter=Q(is_active=True)),
            inactive=Count("id", filter=Q(is_active=False)),
        )

        workspaces = Client.objects.annotate(
            event_count=Count("events", distinct=True),
            recent_event_count=Count(
                "events",
                filter=Q(
                    events__created_at__gte=window_start,
                    events__created_at__lte=now,
                ),
                distinct=True,
            ),
            delivery_count=Count("events__deliveries", distinct=True),
            recent_delivery_count=Count(
                "events__deliveries",
                filter=Q(
                    events__deliveries__created_at__gte=window_start,
                    events__deliveries__created_at__lte=now,
                ),
                distinct=True,
            ),
            delivered_count=Count(
                "events__deliveries",
                filter=Q(
                    events__deliveries__status=Delivery.Status.DELIVERED
                ),
                distinct=True,
            ),
            failed_count=Count(
                "events__deliveries",
                filter=Q(
                    events__deliveries__status=Delivery.Status.FAILED
                ),
                distinct=True,
            ),
        ).order_by("name", "pk")

        workspace_total = workspace_counts["total"]
        workspace_pages = max(
            1, (workspace_total + page_size - 1) // page_size
        )
        workspace_offset = (page - 1) * page_size
        workspace_items = workspaces[
            workspace_offset:workspace_offset + page_size
        ]

        oldest_queued_at = delivery_counts["oldest_queued_at"]
        oldest_outbox_at = outbox_counts["oldest_created_at"]
        average_response_time = attempt_metrics["average_response_time_ms"]

        worker_cutoff = now - timedelta(seconds=30)
        known_workers = WorkerInstance.objects.count()
        active_worker_query = WorkerInstance.objects.filter(
            last_seen_at__gte=worker_cutoff
        )
        active_workers = active_worker_query.count()
        fresh_healthy = Q(
            kafka_status="healthy",
            kafka_metrics_at__gte=worker_cutoff,
            consumer_lag__isnull=False,
            assigned_partitions__gt=0,
        )
        kafka_metrics = active_worker_query.aggregate(
            healthy_worker_count=Count("instance_id", filter=fresh_healthy),
            unavailable_worker_count=Count(
                "instance_id",
                filter=Q(
                    kafka_status="unavailable",
                    kafka_metrics_at__gte=worker_cutoff,
                ),
            ),
            total_consumer_lag=Sum("consumer_lag", filter=fresh_healthy),
            total_assigned_partitions=Sum(
                "assigned_partitions", filter=fresh_healthy
            ),
            latest_kafka_metrics_at=Max(
                "kafka_metrics_at", filter=fresh_healthy
            ),
        )
        if (
            active_workers > 0
            and kafka_metrics["healthy_worker_count"] == active_workers
        ):
            kafka_status = "healthy"
            consumer_lag = kafka_metrics["total_consumer_lag"]
            assigned_partitions = kafka_metrics["total_assigned_partitions"]
            latest_metrics_at = kafka_metrics["latest_kafka_metrics_at"]
        elif kafka_metrics["unavailable_worker_count"]:
            kafka_status = "unavailable"
            consumer_lag = None
            assigned_partitions = None
            latest_metrics_at = None
        else:
            kafka_status = "unknown"
            consumer_lag = None
            assigned_partitions = None
            latest_metrics_at = None

        # Keep the original top-level fields temporarily for compatibility.
        # New consumers should use all_time, activity_24h, and queue.
        return Response({
            "generated_at": now,
            "windows": {
                "activity_hours": 24,
                "stale_processing_seconds": 300,
            },
            "workspaces": {
                "total": workspace_total,
                "active": workspace_counts["active"],
                "inactive": workspace_counts["inactive"],
                "page": page,
                "page_size": page_size,
                "pages": workspace_pages,
                "has_next": page < workspace_pages,
                "has_previous": page > 1,
                "items": [
                    {
                        "id": str(client.pk),
                        "client_no": client.client_no,
                        "name": client.name,
                        "is_active": client.is_active,
                        "events": client.event_count,
                        "deliveries": client.delivery_count,
                        "delivered": client.delivered_count,
                        "failed": client.failed_count,
                        "events_all_time": client.event_count,
                        "events_created_24h": client.recent_event_count,
                        "deliveries_all_time": client.delivery_count,
                        "deliveries_created_24h": client.recent_delivery_count,
                        "delivered_current_status_all_time":
                            client.delivered_count,
                        "failed_current_status_all_time": client.failed_count,
                    }
                    for client in workspace_items
                ],
            },
            "all_time": {
                "deliveries": {
                    "total": delivery_counts["total"],
                    "queued": delivery_counts["queued"],
                    "processing": delivery_counts["processing"],
                    "delivered": delivery_counts["delivered"],
                    "failed": delivery_counts["failed"],
                    "terminal_success_rate_percent": terminal_success_rate,
                },
            },
            "activity_24h": {
                "events_created": Event.objects.filter(
                    created_at__gte=window_start,
                    created_at__lte=now,
                ).count(),
                "deliveries_created": recent_delivery_counts["total"],
                "delivery_creation_cohort_current_status": {
                    "queued": recent_delivery_counts["queued"],
                    "processing": recent_delivery_counts["processing"],
                    "delivered": recent_delivery_counts["delivered"],
                    "failed": recent_delivery_counts["failed"],
                },
                "attempts": {
                    "total": attempt_metrics["total"],
                    "successful": attempt_metrics["successful"],
                    "failed": attempt_metrics["failed"],
                    "average_response_time_ms": (
                        round(average_response_time, 2)
                        if average_response_time is not None
                        else None
                    ),
                },
            },
            "queue": {
                "deliveries": {
                    "queued_total": delivery_counts["queued"],
                    "due_for_retry": queued_counts["due"],
                    "scheduled_for_future": queued_counts["scheduled"],
                    "missing_retry_timestamp": queued_counts[
                        "missing_retry_time"
                    ],
                    "oldest_queued_created_at": oldest_queued_at,
                    "oldest_queued_age_seconds": (
                        max(0, int((now - oldest_queued_at).total_seconds()))
                        if oldest_queued_at
                        else None
                    ),
                    "stale_processing_candidates": stale_processing.count(),
                    "stale_threshold_seconds": 300,
                },
                "outbox": {
                    "pending": outbox_counts["pending"],
                    "due_for_publish": outbox_counts["due"],
                    "scheduled_for_future": outbox_counts["scheduled"],
                    "oldest_pending_created_at": oldest_outbox_at,
                    "oldest_pending_age_seconds": (
                        max(0, int((now - oldest_outbox_at).total_seconds()))
                        if oldest_outbox_at
                        else None
                    ),
                },
            },
            "deliveries": {
                "total": delivery_counts["total"],
                "queued": delivery_counts["queued"],
                "processing": delivery_counts["processing"],
                "delivered": delivery_counts["delivered"],
                "failed": delivery_counts["failed"],
                "terminal_success_rate_percent": terminal_success_rate,
                "average_attempt_latency_ms": (
                    round(average_response_time, 2)
                    if average_response_time is not None
                    else None
                ),
                "latency_window_hours": 24,
                "oldest_queued_at": oldest_queued_at,
                "oldest_queued_age_seconds": (
                    max(0, int((now - oldest_queued_at).total_seconds()))
                    if oldest_queued_at
                    else None
                ),
                "stale_processing_candidates": stale_processing.count(),
                "stale_threshold_seconds": 300,
            },
            "outbox": {
                "pending": outbox_counts["pending"],
                "oldest_pending_at": oldest_outbox_at,
                "oldest_pending_age_seconds": (
                    max(0, int((now - oldest_outbox_at).total_seconds()))
                    if oldest_outbox_at
                    else None
                ),
            },
            "infrastructure": {
                "worker_status": (
                    "healthy" if active_workers else
                    "stale" if known_workers else "unknown"
                ),
                "known_worker_instances": known_workers,
                "active_worker_instances": active_workers,
                "heartbeat_timeout_seconds": 30,
                "kafka_status": kafka_status,
                "consumer_lag": consumer_lag,
                "assigned_partitions": assigned_partitions,
                "kafka_metrics_at": latest_metrics_at,
            },
        })
