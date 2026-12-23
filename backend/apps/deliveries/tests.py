import uuid
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import call, patch

from cryptography.fernet import Fernet
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone
from rest_framework.test import APIClient

from apps.core.credentials import issue_integration_credential
from apps.core.models import Client
from apps.deliveries.models import Delivery, DeliveryAttempt, OutboxMessage
from apps.deliveries.retry import (
    RETRY_DELAYS_SECONDS,
    is_retryable_failure,
    schedule_retry,
)
from apps.events.models import Event
from apps.webhooks.models import WebhookEndpoint
from apps.webhooks.signing import encrypt_signing_secret


class RetryabilityTests(SimpleTestCase):
    def test_network_error_is_retryable(self):
        self.assertTrue(is_retryable_failure(None))

    def test_timeout_and_rate_limit_are_retryable(self):
        self.assertTrue(is_retryable_failure(408))
        self.assertTrue(is_retryable_failure(429))

    def test_server_errors_are_retryable(self):
        for status_code in (500, 502, 503, 599):
            with self.subTest(status_code=status_code):
                self.assertTrue(is_retryable_failure(status_code))

    def test_client_errors_are_not_retryable(self):
        for status_code in (400, 401, 403, 404, 422):
            with self.subTest(status_code=status_code):
                self.assertFalse(is_retryable_failure(status_code))


class RetrySchedulingTests(SimpleTestCase):
    def make_delivery(self, attempt_count, max_attempts=5):
        return SimpleNamespace(
            attempt_count=attempt_count,
            max_attempts=max_attempts,
            status=Delivery.Status.FAILED,
            next_retry_at=None,
        )

    def test_retry_delays_use_exponential_backoff(self):
        for attempt_number, expected_delay in enumerate(
            RETRY_DELAYS_SECONDS, start=1
        ):
            with self.subTest(attempt_number=attempt_number):
                delivery = self.make_delivery(attempt_number)

                before = timezone.now()
                scheduled = schedule_retry(delivery, 503)
                after = timezone.now()

                self.assertTrue(scheduled)
                self.assertEqual(delivery.status, Delivery.Status.QUEUED)
                self.assertGreaterEqual(
                    delivery.next_retry_at,
                    before + timedelta(seconds=expected_delay),
                )
                self.assertLessEqual(
                    delivery.next_retry_at,
                    after + timedelta(seconds=expected_delay),
                )

    def test_permanent_failure_is_not_retried(self):
        delivery = self.make_delivery(attempt_count=1)

        scheduled = schedule_retry(delivery, 422)

        self.assertFalse(scheduled)
        self.assertEqual(delivery.status, Delivery.Status.FAILED)
        self.assertIsNone(delivery.next_retry_at)

    def test_maximum_attempts_stops_retries(self):
        delivery = self.make_delivery(attempt_count=5)

        scheduled = schedule_retry(delivery, 503)

        self.assertFalse(scheduled)
        self.assertEqual(delivery.status, Delivery.Status.FAILED)
        self.assertIsNone(delivery.next_retry_at)

    def test_custom_attempt_limit_is_respected(self):
        delivery = self.make_delivery(attempt_count=2, max_attempts=2)

        scheduled = schedule_retry(delivery, 503)

        self.assertFalse(scheduled)
        self.assertEqual(delivery.status, Delivery.Status.FAILED)
        self.assertIsNone(delivery.next_retry_at)




class DeliveryRetryCommandTests(TestCase):
    def setUp(self):
        tenant = Client.objects.create(
            client_no="retry-command-test",
            name="Retry Command Test",
            email="retry-command@example.com",
        )
        event = Event.objects.create(
            client=tenant,
            event_type="order.created",
            payload={
                "order_ref": "ORD-RETRY-TEST",
                "amount_minor": 200000,
                "currency": "PHP",
                "status": "placed",
            },
        )
        endpoint = WebhookEndpoint.objects.create(
            client=tenant,
            slug="retry-test",
            name="Retry Test",
            url="http://127.0.0.1:8002/api/v1/webhooks/hookrelay",
            event_types=["order.created"],
            is_active=True,
        )
        self.delivery = Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=Delivery.Status.QUEUED,
            attempt_count=1,
            max_attempts=5,
            next_retry_at=timezone.now() - timedelta(seconds=1),
        )

    def run_processor(self, **options):
        defaults = {"stale_after_seconds": 300}
        defaults.update(options)
        call_command("process_delivery_retries", **defaults)

    def test_due_retry_is_queued_and_claimed(self):
        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.PROCESSING,
        )
        self.assertIsNotNone(self.delivery.claim_token)

        outbox = OutboxMessage.objects.get(delivery=self.delivery)
        self.assertEqual(outbox.status, OutboxMessage.Status.PENDING)
        self.assertEqual(outbox.claim_token, self.delivery.claim_token)
        self.assertEqual(
            outbox.task_payload["delivery_id"],
            self.delivery.pk,
        )

    def test_outbox_creation_failure_rolls_back_retry_claim(self):
        with patch(
            "apps.deliveries.claims.enqueue_delivery_task",
            side_effect=RuntimeError("Database unavailable"),
        ):
            self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.QUEUED)
        self.assertIsNone(self.delivery.claim_token)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_future_retry_is_not_queued(self):
        self.delivery.next_retry_at = timezone.now() + timedelta(hours=1)
        self.delivery.save(update_fields=["next_retry_at"])

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.QUEUED)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_stale_queued_delivery_without_retry_time_is_recovered(self):
        self.delivery.next_retry_at = None
        self.delivery.save(update_fields=["next_retry_at"])

        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now() - timedelta(minutes=10)
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.PROCESSING,
        )
        self.assertEqual(self.delivery.attempt_count, 1)
        self.assertIsNotNone(self.delivery.claim_token)
        self.assertEqual(
            OutboxMessage.objects.get(delivery=self.delivery).status,
            OutboxMessage.Status.PENDING,
        )

    def test_stale_processing_delivery_is_recovered(self):
        self.delivery.status = Delivery.Status.PROCESSING
        self.delivery.save(update_fields=["status"])

        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now() - timedelta(minutes=10)
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.PROCESSING,
        )
        self.assertEqual(
            self.delivery.last_error,
            "Recovered stale processing delivery.",
        )
        self.assertIsNotNone(self.delivery.claim_token)
        self.assertEqual(
            OutboxMessage.objects.get(delivery=self.delivery).status,
            OutboxMessage.Status.PENDING,
        )

    def test_fresh_heartbeat_prevents_recovery_when_updated_at_is_old(self):
        token = uuid.uuid4()
        self.delivery.status = Delivery.Status.PROCESSING
        self.delivery.claim_token = token
        self.delivery.worker_heartbeat_at = timezone.now()
        self.delivery.save(
            update_fields=[
                "status",
                "claim_token",
                "worker_heartbeat_at",
            ]
        )

        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now() - timedelta(minutes=10)
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.PROCESSING)
        self.assertEqual(self.delivery.claim_token, token)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_stale_heartbeat_triggers_recovery_when_updated_at_is_recent(self):
        token = uuid.uuid4()
        self.delivery.status = Delivery.Status.PROCESSING
        self.delivery.claim_token = token
        self.delivery.worker_heartbeat_at = (
            timezone.now() - timedelta(minutes=10)
        )
        self.delivery.save(
            update_fields=[
                "status",
                "claim_token",
                "worker_heartbeat_at",
            ]
        )
        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now()
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.PROCESSING)
        self.assertNotEqual(self.delivery.claim_token, token)
        self.assertEqual(
            self.delivery.last_error,
            "Recovered stale processing delivery.",
        )
        self.assertIsNotNone(self.delivery.worker_heartbeat_at)
        self.assertEqual(
            OutboxMessage.objects.get(delivery=self.delivery).status,
            OutboxMessage.Status.PENDING,
        )

    def test_stale_processing_with_pending_outbox_is_not_recovered(self):
        token = uuid.uuid4()
        self.delivery.status = Delivery.Status.PROCESSING
        self.delivery.claim_token = token
        self.delivery.save(update_fields=["status", "claim_token"])

        OutboxMessage.objects.create(
            delivery=self.delivery,
            claim_token=token,
            task_payload={"delivery_id": self.delivery.pk},
            next_attempt_at=timezone.now() + timedelta(minutes=5),
        )

        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now() - timedelta(minutes=10)
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.PROCESSING,
        )
        self.assertEqual(self.delivery.claim_token, token)
        self.assertEqual(OutboxMessage.objects.count(), 1)

    def test_stale_delivery_at_attempt_limit_is_failed(self):
        self.delivery.status = Delivery.Status.PROCESSING
        self.delivery.attempt_count = self.delivery.max_attempts
        self.delivery.save(update_fields=["status", "attempt_count"])

        Delivery.objects.filter(pk=self.delivery.pk).update(
            updated_at=timezone.now() - timedelta(minutes=10)
        )

        self.run_processor()

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.FAILED)
        self.assertIsNone(self.delivery.next_retry_at)
        self.assertEqual(OutboxMessage.objects.count(), 0)

@override_settings(
    HOOKRELAY_WORKER_SECRET="test-worker-secret-at-least-32-characters-long",
    HOOKRELAY_ENDPOINT_ENCRYPTION_KEY=Fernet.generate_key().decode("ascii"),
)
class DeliveryResultCallbackTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.worker_secret = "test-worker-secret-at-least-32-characters-long"
        self.client.credentials(
            HTTP_X_HOOKRELAY_WORKER_SECRET=self.worker_secret
        )

        from apps.core.models import Client

        tenant = Client.objects.create(
            client_no="callback-test",
            name="Callback Test Tenant",
            email="callback-test@example.com",
        )

        event = Event.objects.create(
            client=tenant,
            event_type="order.created",
            payload={
                "order_ref": "ORD-CALLBACK-TEST",
                "amount_minor": 200000,
                "currency": "PHP",
                "status": "placed",
            },
        )

        endpoint = WebhookEndpoint.objects.create(
            client=tenant,
            slug="callback-test",
            name="Callback Test",
            url="http://127.0.0.1:8002/api/v1/webhooks/hookrelay",
            event_types=["order.created"],
            is_active=True,
        )

        self.delivery = Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=Delivery.Status.PROCESSING,
            attempt_count=0,
            max_attempts=5,
            claim_token=uuid.uuid4(),
        )

        self.url = f"/api/deliveries/{self.delivery.pk}/result/"

    def test_missing_worker_secret_rejects_heartbeat_and_result(self):
        anonymous_client = APIClient()

        heartbeat_response = anonymous_client.post(
            f"/api/deliveries/{self.delivery.pk}/heartbeat/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )
        result_response = anonymous_client.post(
            self.url, {}, format="json"
        )

        self.assertIn(heartbeat_response.status_code, (401, 403))
        self.assertIn(result_response.status_code, (401, 403))
        self.assertEqual(
            DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 0
        )

    def test_incorrect_worker_secret_rejects_heartbeat_and_result(self):
        invalid_client = APIClient()
        invalid_client.credentials(
            HTTP_X_HOOKRELAY_WORKER_SECRET="incorrect-worker-secret-value"
        )

        heartbeat_response = invalid_client.post(
            f"/api/deliveries/{self.delivery.pk}/heartbeat/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )
        result_response = invalid_client.post(
            self.url, {}, format="json"
        )

        self.assertIn(heartbeat_response.status_code, (401, 403))
        self.assertIn(result_response.status_code, (401, 403))
        self.assertEqual(
            DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 0
        )

    def test_integration_credential_alone_cannot_call_worker_callbacks(self):
        _, token = issue_integration_credential(
            self.delivery.event.client,
            "callback-security-regression-test",
        )

        integration_client = APIClient()
        integration_client.credentials(
            HTTP_AUTHORIZATION=f"Bearer {token}"
        )

        previous_heartbeat = timezone.now() - timedelta(minutes=3)
        Delivery.objects.filter(pk=self.delivery.pk).update(
            worker_heartbeat_at=previous_heartbeat
        )
        self.delivery.refresh_from_db()

        heartbeat_response = integration_client.post(
            f"/api/deliveries/{self.delivery.pk}/heartbeat/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )
        result_response = integration_client.post(
            self.url,
            {},
            format="json",
        )

        self.assertIn(heartbeat_response.status_code, (401, 403))
        self.assertIn(result_response.status_code, (401, 403))

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.worker_heartbeat_at,
            previous_heartbeat,
        )
        self.assertEqual(
            DeliveryAttempt.objects.filter(delivery=self.delivery).count(),
            0,
        )
        self.assertEqual(self.delivery.status, Delivery.Status.PROCESSING)

    def test_heartbeat_refreshes_current_claim(self):
        before = timezone.now() - timedelta(minutes=2)
        Delivery.objects.filter(pk=self.delivery.pk).update(
            worker_heartbeat_at=before
        )

        response = self.client.post(
            f"/api/deliveries/{self.delivery.pk}/heartbeat/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.data["active"])
        self.delivery.refresh_from_db()
        self.assertGreater(self.delivery.worker_heartbeat_at, before)

    def test_heartbeat_ignores_stale_claim_token(self):
        current_token = self.delivery.claim_token
        old_heartbeat = timezone.now() - timedelta(minutes=2)
        Delivery.objects.filter(pk=self.delivery.pk).update(
            worker_heartbeat_at=old_heartbeat
        )

        response = self.client.post(
            f"/api/deliveries/{self.delivery.pk}/heartbeat/",
            {"claim_token": str(uuid.uuid4())},
            format="json",
        )

        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.data["active"])
        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.claim_token, current_token)
        self.assertEqual(self.delivery.worker_heartbeat_at, old_heartbeat)

    def test_success_callback_requires_http_2xx(self):
        for code in (None, 199, 300, 500):
            with self.subTest(status_code=code):
                payload = {
                    "attempt_id": str(uuid.uuid4()),
                    "claim_token": str(self.delivery.claim_token),
                    "success": True,
                    "response_time_ms": 10,
                }
                if code is not None:
                    payload["http_status_code"] = code
                response = self.client.post(self.url, payload, format="json")
                self.assertEqual(response.status_code, 400)

        self.assertEqual(DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 0)

    def test_failed_callback_rejects_http_2xx(self):
        response = self.client.post(self.url, {
            "attempt_id": str(uuid.uuid4()),
            "claim_token": str(self.delivery.claim_token),
            "success": False,
            "http_status_code": 201,
        }, format="json")
        self.assertEqual(response.status_code, 400)
        self.assertEqual(DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 0)

    def test_network_failure_without_http_status_is_valid(self):
        response = self.client.post(self.url, {
            "attempt_id": str(uuid.uuid4()),
            "claim_token": str(self.delivery.claim_token),
            "success": False,
            "http_status_code": None,
            "error_message": "Connection timed out",
        }, format="json")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 1)

    def test_callback_rejects_oversized_text_fields(self):
        for field, value in (
            ("response_body", "x" * 2001),
            ("error_message", "x" * 4001),
        ):
            with self.subTest(field=field):
                response = self.client.post(self.url, {
                    "attempt_id": str(uuid.uuid4()),
                    "claim_token": str(self.delivery.claim_token),
                    "success": False,
                    field: value,
                }, format="json")
                self.assertEqual(response.status_code, 400)

        self.assertEqual(DeliveryAttempt.objects.filter(delivery=self.delivery).count(), 0)

    def test_duplicate_callback_does_not_create_another_attempt(self):
        attempt_id = str(uuid.uuid4())
        payload = {
            "attempt_id": attempt_id,
            "claim_token": str(self.delivery.claim_token),
            "success": True,
            "http_status_code": 201,
            "response_time_ms": 25,
            "response_body": '{"status":"processed"}',
            "error_message": "",
        }

        first_response = self.client.post(
            self.url, payload, format="json"
        )
        second_response = self.client.post(
            self.url, payload, format="json"
        )

        self.assertEqual(first_response.status_code, 200)
        self.assertEqual(second_response.status_code, 200)
        self.assertEqual(
            second_response.data["message"],
            "Callback already processed.",
        )

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.attempt_count, 1)
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.DELIVERED,
        )
        self.assertEqual(
            DeliveryAttempt.objects.filter(
                delivery=self.delivery
            ).count(),
            1,
        )

    def test_stale_claim_callback_is_ignored(self):
        current_token = self.delivery.claim_token
        stale_token = uuid.uuid4()
        self.assertNotEqual(stale_token, current_token)

        response = self.client.post(
            self.url,
            {
                "attempt_id": str(uuid.uuid4()),
                "claim_token": str(stale_token),
                "success": True,
                "http_status_code": 201,
                "response_time_ms": 25,
                "response_body": "",
                "error_message": "",
            },
            format="json",
        )

        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.data["attempt"])
        self.assertIn("claim is no longer current", response.data["message"])

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.PROCESSING)
        self.assertEqual(self.delivery.attempt_count, 0)
        self.assertEqual(self.delivery.claim_token, current_token)
        self.assertEqual(
            DeliveryAttempt.objects.filter(delivery=self.delivery).count(),
            0,
        )

    def test_callback_at_attempt_limit_is_ignored(self):
        self.delivery.attempt_count = self.delivery.max_attempts
        self.delivery.save(update_fields=["attempt_count"])

        response = self.client.post(
            self.url,
            {
                "attempt_id": str(uuid.uuid4()),
                "claim_token": str(self.delivery.claim_token),
                "success": False,
                "http_status_code": 500,
                "error_message": "Late worker result",
            },
            format="json",
        )

        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.data["attempt"])
        self.assertIn("Maximum automatic attempts reached", response.data["message"])

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.FAILED)
        self.assertEqual(self.delivery.attempt_count, self.delivery.max_attempts)
        self.assertIsNone(self.delivery.claim_token)
        self.assertIsNone(self.delivery.next_retry_at)
        self.assertEqual(
            DeliveryAttempt.objects.filter(delivery=self.delivery).count(),
            0,
        )

    def test_late_callback_does_not_change_failed_delivery(self):
        self.delivery.status = Delivery.Status.FAILED
        self.delivery.attempt_count = 5
        self.delivery.save(
            update_fields=["status", "attempt_count"]
        )

        response = self.client.post(
            self.url,
            {
                "attempt_id": str(uuid.uuid4()),
                "claim_token": str(self.delivery.claim_token),
                "success": True,
                "http_status_code": 201,
                "response_time_ms": 25,
                "response_body": "",
                "error_message": "",
            },
            format="json",
        )

        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.data["attempt"])
        self.assertIn("already terminal", response.data["message"])

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.FAILED,
        )
        self.assertEqual(self.delivery.attempt_count, 5)
        self.assertEqual(
            DeliveryAttempt.objects.filter(
                delivery=self.delivery
            ).count(),
            0,
        )

    def test_signing_secret_requires_worker_secret(self):
        url = f"/api/deliveries/{self.delivery.pk}/signing-secret/"
        payload = {"claim_token": str(self.delivery.claim_token)}

        anonymous = APIClient().post(url, payload, format="json")
        self.assertIn(anonymous.status_code, (401, 403))

        invalid = APIClient()
        invalid.credentials(
            HTTP_X_HOOKRELAY_WORKER_SECRET="incorrect-worker-secret-value"
        )
        response = invalid.post(url, payload, format="json")
        self.assertIn(response.status_code, (401, 403))

    def test_signing_secret_requires_current_claim_and_returns_secret(self):
        secret = "test-endpoint-signing-secret"
        self.delivery.endpoint.signing_secret_encrypted = encrypt_signing_secret(
            secret
        )
        self.delivery.endpoint.save(update_fields=["signing_secret_encrypted"])

        url = f"/api/deliveries/{self.delivery.pk}/signing-secret/"
        stale = self.client.post(
            url,
            {"claim_token": str(uuid.uuid4())},
            format="json",
        )
        self.assertEqual(stale.status_code, 409)

        current = self.client.post(
            url,
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )
        self.assertEqual(current.status_code, 200)
        self.assertEqual(current.data["signing_secret"], secret)

    def test_signing_secret_rejects_endpoint_owned_by_another_client(self):
        from apps.core.models import Client

        other_client = Client.objects.create(
            client_no="callback-other-tenant",
            name="Other Callback Tenant",
            email="callback-other@example.com",
        )
        foreign_endpoint = WebhookEndpoint.objects.create(
            client=other_client,
            slug="foreign-callback-test",
            name="Foreign Callback Endpoint",
            url="http://127.0.0.1:8002/api/v1/webhooks/foreign",
            event_types=["order.created"],
            is_active=True,
            signing_secret_encrypted=encrypt_signing_secret(
                "foreign-tenant-secret"
            ),
        )

        self.delivery.endpoint = foreign_endpoint
        self.delivery.save(update_fields=["endpoint"])

        response = self.client.post(
            f"/api/deliveries/{self.delivery.pk}/signing-secret/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )

        self.assertEqual(response.status_code, 409)
        self.assertNotIn("signing_secret", response.data)

    @patch(
        "apps.webhooks.signing.decrypt_signing_secret",
        side_effect=ImproperlyConfigured("decryption failed"),
    )
    def test_signing_secret_decryption_failure_returns_503(self, decrypt_mock):
        self.delivery.endpoint.signing_secret_encrypted = encrypt_signing_secret(
            "test-placeholder-secret"
        )
        self.delivery.endpoint.save(update_fields=["signing_secret_encrypted"])

        response = self.client.post(
            f"/api/deliveries/{self.delivery.pk}/signing-secret/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )

        self.assertEqual(response.status_code, 503)
        self.assertIn("configuration error", response.data["message"])
        self.assertNotIn("decryption failed", response.data["message"])
        decrypt_mock.assert_called_once()

    def test_signing_secret_rejects_endpoint_without_configured_secret(self):
        response = self.client.post(
            f"/api/deliveries/{self.delivery.pk}/signing-secret/",
            {"claim_token": str(self.delivery.claim_token)},
            format="json",
        )
        self.assertEqual(response.status_code, 409)


class ManualDeliveryRetryTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.tenant = Client.objects.create(
            client_no="manual-retry-test",
            name="Manual Retry Test Tenant",
            email="manual-retry@example.com",
        )
        _, token = issue_integration_credential(
            self.tenant, "manual-retry-test"
        )
        self.client.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")

        event = Event.objects.create(
            client=self.tenant,
            event_type="order.created",
            payload={"order_ref": "ORD-MANUAL-RETRY"},
        )
        endpoint = WebhookEndpoint.objects.create(
            client=self.tenant,
            slug="manual-retry-test",
            name="Manual Retry Test",
            url="http://127.0.0.1:8002/api/v1/webhooks/hookrelay",
            event_types=["order.created"],
            is_active=True,
        )
        self.delivery = Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=Delivery.Status.FAILED,
            attempt_count=5,
            max_attempts=5,
            last_error="Maximum automatic attempts reached.",
        )
        self.url = f"/api/deliveries/{self.delivery.pk}/retry/"

    def test_anonymous_user_cannot_list_or_retry_deliveries(self):
        anonymous_client = APIClient()

        list_response = anonymous_client.get("/api/deliveries/")
        retry_response = anonymous_client.post(self.url, {}, format="json")

        self.assertIn(list_response.status_code, (401, 403))
        self.assertIn(retry_response.status_code, (401, 403))

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.FAILED)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_tenant_cannot_read_or_retry_another_tenants_delivery(self):
        other_tenant = Client.objects.create(
            client_no="other-delivery-tenant",
            name="Other Delivery Tenant",
            email="other-delivery@example.com",
        )
        other_event = Event.objects.create(
            client=other_tenant,
            event_type="order.created",
            payload={"order_ref": "ORD-OTHER-TENANT"},
        )
        other_endpoint = WebhookEndpoint.objects.create(
            client=other_tenant,
            slug="other-delivery-test",
            name="Other Delivery Endpoint",
            url="https://example.com/other-tenant",
            event_types=["order.created"],
            is_active=True,
        )
        other_delivery = Delivery.objects.create(
            event=other_event,
            endpoint=other_endpoint,
            status=Delivery.Status.FAILED,
            attempt_count=5,
            max_attempts=5,
            last_error="Tenant isolation test.",
        )

        list_response = self.client.get("/api/deliveries/")
        detail_response = self.client.get(
            f"/api/deliveries/{other_delivery.pk}/"
        )
        attempts_response = self.client.get(
            f"/api/deliveries/{other_delivery.pk}/attempts/"
        )
        retry_response = self.client.post(
            f"/api/deliveries/{other_delivery.pk}/retry/",
            {},
            format="json",
        )

        self.assertEqual(list_response.status_code, 200)
        listed_ids = {item["id"] for item in list_response.data}
        self.assertIn(self.delivery.pk, listed_ids)
        self.assertNotIn(other_delivery.pk, listed_ids)

        self.assertEqual(detail_response.status_code, 404)
        self.assertEqual(attempts_response.status_code, 404)
        self.assertEqual(retry_response.status_code, 404)

        other_delivery.refresh_from_db()
        self.assertEqual(other_delivery.status, Delivery.Status.FAILED)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_failed_delivery_can_be_queued_for_manual_retry(self):
        self.delivery.attempt_count = 4
        self.delivery.save(update_fields=["attempt_count"])

        response = self.client.post(self.url, {}, format="json")

        self.assertEqual(response.status_code, 202)
        self.assertEqual(
            response.data["message"],
            "Manual retry queued for publication.",
        )

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.PROCESSING,
        )
        self.assertEqual(self.delivery.attempt_count, 4)
        self.assertIsNone(self.delivery.next_retry_at)
        self.assertEqual(self.delivery.last_error, "")
        self.assertIsNotNone(self.delivery.claim_token)

        outbox = OutboxMessage.objects.get(delivery=self.delivery)
        self.assertEqual(outbox.status, OutboxMessage.Status.PENDING)
        self.assertEqual(outbox.claim_token, self.delivery.claim_token)
        self.assertEqual(
            outbox.task_payload["delivery_id"],
            self.delivery.pk,
        )

    def test_exhausted_delivery_cannot_be_manually_retried(self):
        response = self.client.post(self.url, {}, format="json")

        self.assertEqual(response.status_code, 409)
        self.assertIn(
            "Maximum automatic attempts reached",
            response.data["message"],
        )

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.FAILED)
        self.assertEqual(
            self.delivery.attempt_count,
            self.delivery.max_attempts,
        )
        self.assertIsNone(self.delivery.claim_token)
        self.assertEqual(OutboxMessage.objects.count(), 0)

    def test_non_failed_delivery_cannot_be_retried(self):
        self.delivery.status = Delivery.Status.DELIVERED
        self.delivery.save(update_fields=["status"])

        response = self.client.post(self.url, {}, format="json")

        self.assertEqual(response.status_code, 409)
        self.assertEqual(OutboxMessage.objects.count(), 0)

        self.delivery.refresh_from_db()
        self.assertEqual(
            self.delivery.status,
            Delivery.Status.DELIVERED,
        )

    def test_outbox_creation_failure_rolls_back_manual_retry(self):
        self.delivery.attempt_count = 4
        self.delivery.last_error = "Previous retry error."
        self.delivery.save(update_fields=["attempt_count", "last_error"])

        with patch(
            "apps.deliveries.claims.enqueue_delivery_task",
            side_effect=RuntimeError("Database unavailable"),
        ):
            with self.assertRaises(RuntimeError):
                self.client.post(self.url, {}, format="json")

        self.delivery.refresh_from_db()
        self.assertEqual(self.delivery.status, Delivery.Status.FAILED)
        self.assertIsNone(self.delivery.claim_token)
        self.assertEqual(self.delivery.attempt_count, 4)
        self.assertEqual(self.delivery.last_error, "Previous retry error.")
        self.assertEqual(OutboxMessage.objects.count(), 0)


class RetrySchedulerCommandTests(SimpleTestCase):
    command_path = (
        "apps.deliveries.management.commands."
        "run_delivery_retry_scheduler"
    )

    @patch(f"{command_path}.time.sleep", side_effect=KeyboardInterrupt)
    @patch(f"{command_path}.call_command")
    def test_runs_retry_and_outbox_commands_and_stops_cleanly(
        self, call_command_mock, sleep_mock
    ):
        call_command(
            "run_delivery_retry_scheduler",
            interval=0.5,
            batch_size=25,
            stale_after_seconds=120,
        )

        self.assertEqual(
            call_command_mock.call_args_list,
            [
                call(
                    "process_delivery_retries",
                    batch_size=25,
                    stale_after_seconds=120,
                ),
                call("dispatch_outbox", batch_size=25),
            ],
        )
        sleep_mock.assert_called_once_with(0.5)

    @patch(f"{command_path}.time.sleep", side_effect=KeyboardInterrupt)
    @patch(f"{command_path}.call_command")
    def test_outbox_dispatch_runs_even_if_retry_processing_fails(
        self, call_command_mock, sleep_mock
    ):
        from io import StringIO

        call_command_mock.side_effect = [
            RuntimeError("Simulated scheduler failure"),
            None,
        ]
        stdout = StringIO()
        stderr = StringIO()

        call_command(
            "run_delivery_retry_scheduler",
            interval=1,
            stdout=stdout,
            stderr=stderr,
        )

        self.assertEqual(
            call_command_mock.call_args_list,
            [
                call(
                    "process_delivery_retries",
                    batch_size=100,
                    stale_after_seconds=300,
                ),
                call("dispatch_outbox", batch_size=100),
            ],
        )
        sleep_mock.assert_called_once_with(1)
        self.assertIn(
            "process_delivery_retries failed: Simulated scheduler failure",
            stderr.getvalue(),
        )
        self.assertIn("Retry scheduler stopped", stdout.getvalue())

    def test_invalid_options_are_rejected(self):
        for options, expected_message in (
            ({"interval": 0}, "--interval must be greater than zero."),
            ({"batch_size": 0}, "--batch-size must be greater than zero."),
            (
                {"stale_after_seconds": 0},
                "--stale-after-seconds must be greater than zero.",
            ),
        ):
            with self.subTest(options=options):
                with self.assertRaisesMessage(
                    Exception, expected_message
                ):
                    call_command("run_delivery_retry_scheduler", **options)
