from django.test import TestCase
from rest_framework.test import APIClient

from apps.core.credentials import issue_integration_credential
from apps.core.models import Client
from apps.deliveries.models import Delivery, OutboxMessage
from apps.events.models import Event
from apps.webhooks.models import WebhookEndpoint


class EventOutboxTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.tenant = Client.objects.create(
            client_no="event-test",
            name="Event Test Client",
            email="event-test@example.com",
        )
        _, self.token = issue_integration_credential(
            self.tenant,
            "Event test integration",
        )
        self.client.credentials(
            HTTP_AUTHORIZATION=f"Bearer {self.token}"
        )
        self.endpoint = WebhookEndpoint.objects.create(
            client=self.tenant,
            slug="orders-test",
            name="Orders Test Endpoint",
            url="https://example.com/webhooks/orders",
            event_types=["order.created"],
            is_active=True,
        )
        self.payload = {
            "event_type": "order.created",
            "payload": {"order_id": "ORD-1001"},
        }

    def test_event_creation_atomically_queues_delivery_task(self):
        response = self.client.post(
            "/api/events/",
            self.payload,
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(Event.objects.count(), 1)
        self.assertIn("queued for publication", response.data["message"])

        delivery = Delivery.objects.get(endpoint=self.endpoint)
        self.assertEqual(delivery.status, Delivery.Status.PROCESSING)
        self.assertIsNotNone(delivery.claim_token)

        outbox = OutboxMessage.objects.get(delivery=delivery)
        self.assertEqual(outbox.status, OutboxMessage.Status.PENDING)
        self.assertEqual(outbox.claim_token, delivery.claim_token)
        self.assertEqual(
            outbox.task_payload["delivery_id"],
            delivery.pk,
        )
        self.assertEqual(
            outbox.task_payload["claim_token"],
            str(delivery.claim_token),
        )
        self.assertEqual(
            outbox.task_payload["event_type"],
            "order.created",
        )
        self.assertEqual(
            outbox.task_payload["payload"],
            {"order_id": "ORD-1001"},
        )
        self.assertEqual(
            outbox.task_payload["webhook_url"],
            self.endpoint.url,
        )

    def test_idempotent_replay_does_not_create_duplicate_outbox(self):
        payload = {
            **self.payload,
            "idempotency_key": "event-outbox-test-001",
        }

        first_response = self.client.post(
            "/api/events/",
            payload,
            format="json",
        )
        second_response = self.client.post(
            "/api/events/",
            payload,
            format="json",
        )

        self.assertEqual(first_response.status_code, 201)
        self.assertEqual(second_response.status_code, 200)
        self.assertTrue(second_response.data["idempotent_replay"])
        self.assertEqual(Event.objects.count(), 1)
        self.assertEqual(Delivery.objects.count(), 1)
        self.assertEqual(OutboxMessage.objects.count(), 1)

    def test_event_without_matching_endpoint_creates_no_outbox(self):
        payload = {
            "event_type": "invoice.created",
            "payload": {"invoice_id": "INV-1001"},
        }

        response = self.client.post(
            "/api/events/",
            payload,
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(Delivery.objects.count(), 0)
        self.assertEqual(OutboxMessage.objects.count(), 0)
        self.assertIn("no active webhook endpoint", response.data["message"])

    def test_event_creation_requires_integration_credential(self):
        unauthenticated_client = APIClient()

        response = unauthenticated_client.post(
            "/api/events/",
            self.payload,
            format="json",
        )

        self.assertIn(response.status_code, (401, 403))
        self.assertEqual(Event.objects.count(), 0)

    def test_tenant_cannot_retrieve_another_tenants_event_or_deliveries(self):
        other_tenant = Client.objects.create(
            client_no="event-read-other",
            name="Other Event Read Tenant",
            email="other-event-read@example.com",
        )
        other_event = Event.objects.create(
            client=other_tenant,
            event_type="order.created",
            payload={"private_order_id": "OTHER-TENANT-ORDER"},
        )

        detail_response = self.client.get(
            f"/api/events/{other_event.pk}/"
        )
        deliveries_response = self.client.get(
            f"/api/events/{other_event.pk}/deliveries/"
        )

        self.assertEqual(detail_response.status_code, 404)
        self.assertEqual(deliveries_response.status_code, 404)
        self.assertTrue(
            Event.objects.filter(
                pk=other_event.pk,
                client=other_tenant,
            ).exists()
        )

    def test_idempotency_and_endpoint_selection_are_tenant_scoped(self):
        first_response = self.client.post(
            "/api/events/",
            {
                **self.payload,
                "idempotency_key": "shared-key-001",
            },
            format="json",
        )
        self.assertEqual(first_response.status_code, 201)

        other_tenant = Client.objects.create(
            client_no="event-test-other",
            name="Other Event Test Client",
            email="event-test-other@example.com",
        )
        _, other_token = issue_integration_credential(
            other_tenant,
            "Other tenant integration",
        )
        other_endpoint = WebhookEndpoint.objects.create(
            client=other_tenant,
            slug="orders-test",
            name="Other Orders Endpoint",
            url="https://other.example.com/webhooks/orders",
            event_types=["order.created"],
            is_active=True,
        )

        self.client.credentials(
            HTTP_AUTHORIZATION=f"Bearer {other_token}"
        )
        second_response = self.client.post(
            "/api/events/",
            {
                **self.payload,
                "idempotency_key": "shared-key-001",
            },
            format="json",
        )

        self.assertEqual(second_response.status_code, 201)
        self.assertFalse(second_response.data["idempotent_replay"])

        first_event = Event.objects.get(client=self.tenant)
        second_event = Event.objects.get(client=other_tenant)

        self.assertNotEqual(first_event.pk, second_event.pk)
        self.assertEqual(
            Delivery.objects.filter(event=first_event).count(),
            1,
        )
        self.assertEqual(
            Delivery.objects.filter(event=second_event).count(),
            1,
        )
        self.assertEqual(
            Delivery.objects.get(event=first_event).endpoint_id,
            self.endpoint.pk,
        )
        self.assertEqual(
            Delivery.objects.get(event=second_event).endpoint_id,
            other_endpoint.pk,
        )
