import json
import uuid
from datetime import timedelta
from unittest.mock import patch

from django.test import override_settings
from django.utils import timezone
from rest_framework.test import APITestCase

from apps.core.models import Client, WorkerInstance
from apps.deliveries.models import Delivery, DeliveryAttempt, OutboxMessage
from apps.events.models import Event
from apps.webhooks.models import WebhookEndpoint


@override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
class PlatformHealthViewTests(APITestCase):
    def setUp(self):
        self.token = "test-platform-health-token"
        self.user_id = uuid.uuid4()

        identity_response = patch("apps.core.authentication.urlopen")
        self.mock_urlopen = identity_response.start()
        self.addCleanup(identity_response.stop)

        response = self.mock_urlopen.return_value.__enter__.return_value
        response.status = 200
        response.read.return_value = json.dumps({
            "id": str(self.user_id),
            "email": "platform-admin@example.com",
            "is_active": True,
        }).encode()

        self.client.credentials(
            HTTP_AUTHORIZATION=f"Bearer {self.token}"
        )

    def workspace(self, client_no, *, active=True):
        return Client.objects.create(
            client_no=client_no,
            name=client_no.replace("-", " ").title(),
            email=f"{client_no}@example.com",
            is_active=active,
        )

    def delivery(self, workspace, status, *, stale=False, claim_token=None):
        event = Event.objects.create(
            client=workspace,
            event_type="health.test",
            payload={},
        )
        endpoint = WebhookEndpoint.objects.create(
            client=workspace,
            slug=f"endpoint-{event.pk}",
            name="Health test endpoint",
            url="https://example.com/webhook",
            event_types=["health.test"],
        )
        delivery = Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=status,
            claim_token=claim_token,
        )
        if stale:
            Delivery.objects.filter(pk=delivery.pk).update(
                worker_heartbeat_at=timezone.now() - timedelta(minutes=10)
            )
            delivery.refresh_from_db()
        return delivery

    def get_health(self, *, allowed=True):
        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=allowed,
        ) as permission_check:
            response = self.client.get("/api/platform/health/")
        return response, permission_check

    def test_workspace_pagination_is_stable(self):
        self.workspace("pagination-zeta")
        self.workspace("pagination-alpha")

        expected_ids = list(
            Client.objects.order_by("name", "pk")
            .values_list("pk", flat=True)[:2]
        )

        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=True,
        ):
            first = self.client.get(
                "/api/platform/health/?page=1&page_size=1"
            )
            second = self.client.get(
                "/api/platform/health/?page=2&page_size=1"
            )

        self.assertEqual(first.status_code, 200)
        self.assertEqual(second.status_code, 200)
        first_data = first.json()["workspaces"]
        second_data = second.json()["workspaces"]

        self.assertEqual(first_data["total"], Client.objects.count())
        self.assertEqual(second_data["total"], Client.objects.count())
        self.assertEqual(first_data["page"], 1)
        self.assertEqual(second_data["page"], 2)
        self.assertEqual(first_data["page_size"], 1)
        self.assertEqual(first_data["pages"], Client.objects.count())
        self.assertTrue(first_data["has_next"])
        self.assertFalse(first_data["has_previous"])
        self.assertTrue(second_data["has_previous"])
        self.assertEqual(
            [first_data["items"][0]["id"], second_data["items"][0]["id"]],
            [str(value) for value in expected_ids],
        )

    def test_workspace_pagination_validates_and_caps_parameters(self):
        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=True,
        ):
            for query in (
                "?page=abc",
                "?page_size=abc",
                "?page=0",
                "?page_size=0",
                "?page=-1",
            ):
                with self.subTest(query=query):
                    response = self.client.get(
                        f"/api/platform/health/{query}"
                    )
                    self.assertEqual(response.status_code, 400)

            capped = self.client.get(
                "/api/platform/health/?page=1&page_size=500"
            )

        self.assertEqual(capped.status_code, 200)
        self.assertEqual(capped.json()["workspaces"]["page_size"], 100)
        self.assertLessEqual(
            len(capped.json()["workspaces"]["items"]), 100
        )

    def test_workspace_pagination_beyond_last_page_is_empty(self):
        self.workspace("pagination-out-of-range")

        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=True,
        ):
            response = self.client.get(
                "/api/platform/health/?page=999999&page_size=1"
            )

        self.assertEqual(response.status_code, 200)
        workspaces = response.json()["workspaces"]
        self.assertEqual(workspaces["page"], 999999)
        self.assertEqual(workspaces["total"], Client.objects.count())
        self.assertEqual(workspaces["items"], [])
        self.assertFalse(workspaces["has_next"])
        self.assertTrue(workspaces["has_previous"])

    def test_platform_permission_is_required(self):
        response, permission_check = self.get_health(allowed=False)

        self.assertEqual(response.status_code, 403)
        permission_check.assert_called_once_with(
            self.token,
            "hookrelay.platform_admin",
            self.user_id,
        )

    def test_aggregates_workspaces_terminal_success_and_latency(self):
        baseline_clients = Client.objects.count()
        baseline_active = Client.objects.filter(is_active=True).count()
        baseline_inactive = Client.objects.filter(is_active=False).count()
        baseline_statuses = {
            status: Delivery.objects.filter(status=status).count()
            for status, _label in Delivery.Status.choices
        }
        window_start = timezone.now() - timedelta(hours=24)
        baseline_latencies = list(
            DeliveryAttempt.objects.filter(
                attempted_at__gte=window_start,
                response_time_ms__isnull=False,
            ).values_list("response_time_ms", flat=True)
        )

        active = self.workspace("health-active")
        self.workspace("health-inactive", active=False)

        delivered = self.delivery(active, Delivery.Status.DELIVERED)
        failed = self.delivery(active, Delivery.Status.FAILED)
        self.delivery(active, Delivery.Status.QUEUED)

        DeliveryAttempt.objects.create(
            delivery=delivered,
            attempt_number=1,
            result=DeliveryAttempt.Result.SUCCESS,
            response_time_ms=100,
        )
        DeliveryAttempt.objects.create(
            delivery=failed,
            attempt_number=1,
            result=DeliveryAttempt.Result.FAILURE,
            response_time_ms=300,
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        data = response.json()

        self.assertEqual(data["workspaces"]["total"], baseline_clients + 2)
        self.assertEqual(data["workspaces"]["active"], baseline_active + 1)
        self.assertEqual(
            data["workspaces"]["inactive"], baseline_inactive + 1
        )
        self.assertEqual(data["deliveries"]["total"], sum(baseline_statuses.values()) + 3)
        self.assertEqual(
            data["deliveries"]["queued"],
            baseline_statuses[Delivery.Status.QUEUED] + 1,
        )
        self.assertEqual(
            data["deliveries"]["delivered"],
            baseline_statuses[Delivery.Status.DELIVERED] + 1,
        )
        self.assertEqual(
            data["deliveries"]["failed"],
            baseline_statuses[Delivery.Status.FAILED] + 1,
        )

        terminal_count = (
            baseline_statuses[Delivery.Status.DELIVERED]
            + baseline_statuses[Delivery.Status.FAILED]
            + 2
        )
        expected_success_rate = round(
            (
                baseline_statuses[Delivery.Status.DELIVERED] + 1
            ) * 100 / terminal_count,
            2,
        )
        self.assertEqual(
            data["deliveries"]["terminal_success_rate_percent"],
            expected_success_rate,
        )

        expected_average = round(
            (sum(baseline_latencies) + 100 + 300)
            / (len(baseline_latencies) + 2),
            2,
        )
        self.assertEqual(
            data["deliveries"]["average_attempt_latency_ms"],
            expected_average,
        )

        workspace_data = next(
            item for item in data["workspaces"]["items"]
            if item["id"] == str(active.pk)
        )
        self.assertEqual(workspace_data["events"], 3)
        self.assertEqual(workspace_data["deliveries"], 3)
        self.assertEqual(workspace_data["delivered"], 1)
        self.assertEqual(workspace_data["failed"], 1)

        self.assertEqual(data["infrastructure"]["worker_status"], "unknown")
        self.assertEqual(data["infrastructure"]["kafka_status"], "unknown")
        self.assertIsNone(data["infrastructure"]["consumer_lag"])

    def test_aggregates_fresh_kafka_lag_across_active_workers(self):
        now = timezone.now()
        WorkerInstance.objects.create(
            instance_id=uuid.uuid4(),
            last_seen_at=now,
            kafka_status="healthy",
            consumer_lag=7,
            assigned_partitions=2,
            kafka_metrics_at=now,
        )
        WorkerInstance.objects.create(
            instance_id=uuid.uuid4(),
            last_seen_at=now,
            kafka_status="healthy",
            consumer_lag=3,
            assigned_partitions=1,
            kafka_metrics_at=now,
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        infrastructure = response.json()["infrastructure"]
        self.assertEqual(infrastructure["kafka_status"], "healthy")
        self.assertEqual(infrastructure["consumer_lag"], 10)
        self.assertEqual(infrastructure["assigned_partitions"], 3)
        self.assertIsNotNone(infrastructure["kafka_metrics_at"])

    def test_stale_kafka_telemetry_is_unknown(self):
        now = timezone.now()
        WorkerInstance.objects.create(
            instance_id=uuid.uuid4(),
            last_seen_at=now,
            kafka_status="healthy",
            consumer_lag=12,
            assigned_partitions=2,
            kafka_metrics_at=now - timedelta(seconds=45),
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        infrastructure = response.json()["infrastructure"]
        self.assertEqual(infrastructure["kafka_status"], "unknown")
        self.assertIsNone(infrastructure["consumer_lag"])
        self.assertIsNone(infrastructure["assigned_partitions"])
        self.assertIsNone(infrastructure["kafka_metrics_at"])

    def test_one_active_worker_without_fresh_metrics_makes_lag_unknown(self):
        now = timezone.now()
        WorkerInstance.objects.create(
            instance_id=uuid.uuid4(),
            last_seen_at=now,
            kafka_status="healthy",
            consumer_lag=5,
            assigned_partitions=1,
            kafka_metrics_at=now,
        )
        WorkerInstance.objects.create(
            instance_id=uuid.uuid4(),
            last_seen_at=now,
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        infrastructure = response.json()["infrastructure"]
        self.assertEqual(infrastructure["kafka_status"], "unknown")
        self.assertIsNone(infrastructure["consumer_lag"])
        self.assertIsNone(infrastructure["assigned_partitions"])

    def test_stale_processing_excludes_pending_outbox_for_same_claim(self):
        workspace = self.workspace("health-stale")
        self.delivery(workspace, Delivery.Status.PROCESSING, stale=True)

        claim = uuid.uuid4()
        protected = self.delivery(
            workspace,
            Delivery.Status.PROCESSING,
            stale=True,
            claim_token=claim,
        )
        OutboxMessage.objects.create(
            delivery=protected,
            claim_token=claim,
            task_payload={"delivery_id": protected.pk},
            next_attempt_at=timezone.now(),
            status=OutboxMessage.Status.PENDING,
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["deliveries"]["stale_processing_candidates"], 1
        )

    def test_empty_metrics_are_null_or_zero_without_division_error(self):
        response, _ = self.get_health()

        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["deliveries"]["total"], 0)
        self.assertIsNone(
            data["deliveries"]["terminal_success_rate_percent"]
        )
        self.assertIsNone(
            data["deliveries"]["average_attempt_latency_ms"]
        )
        self.assertEqual(data["outbox"]["pending"], 0)

    def test_activity_windows_and_queue_readiness_are_distinguished(self):
        baseline_response, _ = self.get_health()
        self.assertEqual(baseline_response.status_code, 200)
        baseline = baseline_response.json()

        workspace = self.workspace("health-windows")

        due = self.delivery(workspace, Delivery.Status.QUEUED)
        future = self.delivery(workspace, Delivery.Status.QUEUED)
        missing = self.delivery(workspace, Delivery.Status.QUEUED)

        now = timezone.now()
        Delivery.objects.filter(pk=due.pk).update(
            next_retry_at=now - timedelta(minutes=1)
        )
        Delivery.objects.filter(pk=future.pk).update(
            next_retry_at=now + timedelta(hours=2)
        )
        # The third queued delivery intentionally has no retry timestamp.

        recent_success = DeliveryAttempt.objects.create(
            delivery=due,
            attempt_number=1,
            result=DeliveryAttempt.Result.SUCCESS,
            response_time_ms=120,
        )
        recent_failure = DeliveryAttempt.objects.create(
            delivery=future,
            attempt_number=1,
            result=DeliveryAttempt.Result.FAILURE,
            response_time_ms=240,
        )
        old_attempt = DeliveryAttempt.objects.create(
            delivery=missing,
            attempt_number=1,
            result=DeliveryAttempt.Result.FAILURE,
            response_time_ms=999,
        )
        DeliveryAttempt.objects.filter(pk=old_attempt.pk).update(
            attempted_at=now - timedelta(hours=25)
        )

        OutboxMessage.objects.create(
            delivery=due,
            claim_token=uuid.uuid4(),
            task_payload={"delivery_id": due.pk},
            next_attempt_at=now - timedelta(minutes=1),
            status=OutboxMessage.Status.PENDING,
        )
        OutboxMessage.objects.create(
            delivery=future,
            claim_token=uuid.uuid4(),
            task_payload={"delivery_id": future.pk},
            next_attempt_at=now + timedelta(hours=2),
            status=OutboxMessage.Status.PENDING,
        )

        response, _ = self.get_health()
        self.assertEqual(response.status_code, 200)
        data = response.json()

        self.assertEqual(
            data["activity_24h"]["events_created"],
            baseline["activity_24h"]["events_created"] + 3,
        )
        self.assertEqual(
            data["activity_24h"]["deliveries_created"],
            baseline["activity_24h"]["deliveries_created"] + 3,
        )
        attempts = data["activity_24h"]["attempts"]
        baseline_attempts = baseline["activity_24h"]["attempts"]
        self.assertEqual(attempts["total"], baseline_attempts["total"] + 2)
        self.assertEqual(
            attempts["successful"], baseline_attempts["successful"] + 1
        )
        self.assertEqual(
            attempts["failed"], baseline_attempts["failed"] + 1
        )

        queue = data["queue"]["deliveries"]
        baseline_queue = baseline["queue"]["deliveries"]
        self.assertEqual(
            queue["due_for_retry"], baseline_queue["due_for_retry"] + 1
        )
        self.assertEqual(
            queue["scheduled_for_future"],
            baseline_queue["scheduled_for_future"] + 1,
        )
        self.assertEqual(
            queue["missing_retry_timestamp"],
            baseline_queue["missing_retry_timestamp"] + 1,
        )

        outbox = data["queue"]["outbox"]
        baseline_outbox = baseline["queue"]["outbox"]
        self.assertEqual(outbox["pending"], baseline_outbox["pending"] + 2)
        self.assertEqual(
            outbox["due_for_publish"], baseline_outbox["due_for_publish"] + 1
        )
        self.assertEqual(
            outbox["scheduled_for_future"],
            baseline_outbox["scheduled_for_future"] + 1,
        )
