from django.test import SimpleTestCase, TestCase, override_settings
from cryptography.fernet import Fernet

from apps.core.credentials import issue_integration_credential
from apps.core.models import Client
from rest_framework.test import APIClient

from apps.webhooks.models import WebhookEndpoint
from apps.deliveries.models import Delivery
from apps.events.models import Event
from apps.webhooks.signing import decrypt_signing_secret, verify_webhook_signature


class WebhookEndpointURLValidationTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.tenant = Client.objects.create(
            client_no="webhook-test-tenant",
            name="Webhook Test Tenant",
            email="webhook-test@example.com",
        )
        _, token = issue_integration_credential(
            self.tenant, "webhook-tests"
        )
        self.client.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")
        self.payload = {
            "slug": "url-validation-test",
            "name": "URL Validation Test",
            "url": "https://example.com/webhooks/orders",
            "event_types": ["order.created"],
            "is_active": True,
        }

    def test_accepts_https_destination(self):
        response = self.client.post(
            "/api/webhooks/",
            self.payload,
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(WebhookEndpoint.objects.count(), 1)

    @override_settings(DEBUG=True)
    def test_accepts_local_http_destination(self):
        payload = {
            **self.payload,
            "url": "http://127.0.0.1:8001/api/dev/receiver/",
        }

        response = self.client.post(
            "/api/webhooks/",
            payload,
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(WebhookEndpoint.objects.count(), 1)

    def test_rejects_non_public_ip_literals_when_debug_disabled(self):
        from django.test import override_settings

        private_urls = [
            "http://127.0.0.1:8001/receiver",
            "http://10.0.0.5/receiver",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/receiver",
            "http://[fc00::1]/receiver",
            "http://localhost/receiver",
            "http://service.localhost/receiver",
            "http://metadata.google.internal/receiver",
        ]

        with override_settings(DEBUG=False):
            for url in private_urls:
                with self.subTest(url=url):
                    response = self.client.post(
                        "/api/webhooks/",
                        {**self.payload, "url": url},
                        format="json",
                    )
                    self.assertEqual(response.status_code, 400, url)

    def test_rejects_embedded_url_credentials(self):
        payload = {
            **self.payload,
            "url": "https://user:password@example.com/webhooks",
        }

        response = self.client.post(
            "/api/webhooks/",
            payload,
            format="json",
        )

        self.assertEqual(response.status_code, 400)
        self.assertIn("url", response.data)

    def test_rejects_ftp_destination(self):
        payload = {
            **self.payload,
            "url": "ftp://example.com/webhooks/orders",
        }

        response = self.client.post(
            "/api/webhooks/",
            payload,
            format="json",
        )

        self.assertEqual(response.status_code, 400)
        self.assertIn("url", response.data)
        self.assertEqual(WebhookEndpoint.objects.count(), 0)

    def test_anonymous_requests_cannot_list_or_create_endpoints(self):
        anonymous = APIClient()

        list_response = anonymous.get("/api/webhooks/")
        create_response = anonymous.post(
            "/api/webhooks/",
            self.payload,
            format="json",
        )

        self.assertIn(list_response.status_code, (401, 403))
        self.assertIn(create_response.status_code, (401, 403))
        self.assertEqual(WebhookEndpoint.objects.count(), 0)

    def test_tenant_only_lists_and_retrieves_its_own_endpoints(self):
        own_response = self.client.post(
            "/api/webhooks/",
            self.payload,
            format="json",
        )
        self.assertEqual(own_response.status_code, 201)
        own_id = own_response.data["id"]

        other_tenant = Client.objects.create(
            client_no="webhook-other-tenant",
            name="Other Webhook Tenant",
            email="other-webhook@example.com",
        )
        other_endpoint = WebhookEndpoint.objects.create(
            client=other_tenant,
            slug="private-endpoint",
            name="Private Endpoint",
            url="https://other.example.com/hook",
            event_types=["order.created"],
        )

        list_response = self.client.get("/api/webhooks/")
        self.assertEqual(list_response.status_code, 200)
        listed_ids = {item["id"] for item in list_response.data}
        self.assertEqual(listed_ids, {own_id})

        foreign_detail = self.client.get(
            f"/api/webhooks/{other_endpoint.pk}/"
        )
        self.assertEqual(foreign_detail.status_code, 404)

    def test_tenant_cannot_update_or_delete_another_tenants_endpoint(self):
        other_tenant = Client.objects.create(
            client_no="webhook-write-other",
            name="Other Webhook Write Tenant",
            email="other-webhook-write@example.com",
        )
        other_endpoint = WebhookEndpoint.objects.create(
            client=other_tenant,
            slug="foreign-write-endpoint",
            name="Foreign Endpoint",
            url="https://other.example.com/original",
            event_types=["order.created"],
        )

        patch_response = self.client.patch(
            f"/api/webhooks/{other_endpoint.pk}/",
            {"name": "Unauthorized rename"},
            format="json",
        )
        self.assertEqual(patch_response.status_code, 404)

        delete_response = self.client.delete(
            f"/api/webhooks/{other_endpoint.pk}/"
        )
        self.assertEqual(delete_response.status_code, 404)

        other_endpoint.refresh_from_db()
        self.assertEqual(other_endpoint.name, "Foreign Endpoint")
        self.assertEqual(
            other_endpoint.url,
            "https://other.example.com/original",
        )
        self.assertTrue(
            WebhookEndpoint.objects.filter(
                pk=other_endpoint.pk,
                client=other_tenant,
            ).exists()
        )

    def test_created_endpoint_is_owned_by_authenticated_tenant(self):
        response = self.client.post(
            "/api/webhooks/",
            self.payload,
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        endpoint = WebhookEndpoint.objects.get(pk=response.data["id"])
        self.assertEqual(endpoint.client_id, self.tenant.pk)


class WebhookEndpointDeliveryCountsTests(TestCase):
    def setUp(self):
        self.api = APIClient()
        self.tenant = Client.objects.create(
            client_no="delivery-counts-tenant",
            name="Delivery Counts Tenant",
            email="delivery-counts@example.com",
        )
        _, token = issue_integration_credential(
            self.tenant, "delivery-counts-tests"
        )
        self.api.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")

        self.endpoint = WebhookEndpoint.objects.create(
            client=self.tenant,
            slug="counts-endpoint",
            name="Counts Endpoint",
            url="https://example.com/counts",
            event_types=["order.created"],
        )

    def add_delivery(self, client, endpoint, status_value):
        event = Event.objects.create(
            client=client,
            event_type="order.created",
            payload={},
        )
        return Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=status_value,
        )

    def test_counts_statuses_and_total_for_authenticated_tenant(self):
        self.add_delivery(self.tenant, self.endpoint, Delivery.Status.DELIVERED)
        self.add_delivery(self.tenant, self.endpoint, Delivery.Status.FAILED)
        self.add_delivery(self.tenant, self.endpoint, Delivery.Status.QUEUED)
        self.add_delivery(self.tenant, self.endpoint, Delivery.Status.PROCESSING)

        response = self.api.get("/api/webhooks/delivery-counts/")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["total_deliveries"], 4)
        self.assertEqual(len(response.data["counts"]), 1)
        self.assertEqual(
            response.data["counts"][0],
            {
                "endpoint_id": self.endpoint.pk,
                "total": 4,
                "delivered": 1,
                "failed": 1,
                "in_progress": 2,
            },
        )

    def test_counts_exclude_other_tenants(self):
        other = Client.objects.create(
            client_no="delivery-counts-other",
            name="Other Counts Tenant",
            email="delivery-counts-other@example.com",
        )
        other_endpoint = WebhookEndpoint.objects.create(
            client=other,
            slug="other-counts-endpoint",
            name="Other Counts Endpoint",
            url="https://other.example.com/counts",
            event_types=["order.created"],
        )
        self.add_delivery(other, other_endpoint, Delivery.Status.FAILED)
        self.add_delivery(self.tenant, self.endpoint, Delivery.Status.DELIVERED)

        response = self.api.get("/api/webhooks/delivery-counts/")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["total_deliveries"], 1)
        self.assertEqual(
            [row["endpoint_id"] for row in response.data["counts"]],
            [self.endpoint.pk],
        )

    def test_anonymous_cannot_access_delivery_counts(self):
        response = APIClient().get("/api/webhooks/delivery-counts/")
        self.assertIn(response.status_code, (401, 403))


@override_settings(
    HOOKRELAY_ENDPOINT_ENCRYPTION_KEY=Fernet.generate_key().decode("ascii")
)
class WebhookEndpointSigningSecretTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.tenant = Client.objects.create(
            client_no="signing-test-tenant",
            name="Signing Test Tenant",
            email="signing-test@example.com",
        )
        _, token = issue_integration_credential(self.tenant, "signing-tests")
        self.client.credentials(HTTP_AUTHORIZATION=f"Bearer {token}")
        self.payload = {
            "slug": "signed-endpoint",
            "name": "Signed Endpoint",
            "url": "https://example.com/hooks",
            "event_types": ["order.created"],
            "is_active": True,
        }

    def test_create_returns_secret_once_and_stores_only_ciphertext(self):
        response = self.client.post(
            "/api/webhooks/", self.payload, format="json"
        )

        self.assertEqual(response.status_code, 201)
        secret = response.data["signing_secret"]
        self.assertTrue(secret)

        endpoint = WebhookEndpoint.objects.get(pk=response.data["id"])
        self.assertNotEqual(endpoint.signing_secret_encrypted, secret)
        self.assertEqual(
            decrypt_signing_secret(endpoint.signing_secret_encrypted), secret
        )

        # Creation returns the plaintext secret once; never expose ciphertext.
        self.assertEqual(response.data["signing_secret"], secret)
        self.assertNotIn("signing_secret_encrypted", response.data)

        detail = self.client.get(f"/api/webhooks/{endpoint.pk}/")
        self.assertEqual(detail.status_code, 200)
        self.assertNotIn("signing_secret", detail.data)
        self.assertNotIn("signing_secret_encrypted", detail.data)

        listing = self.client.get("/api/webhooks/")
        self.assertEqual(listing.status_code, 200)
        self.assertNotIn("signing_secret", listing.data[0])
        self.assertNotIn("signing_secret_encrypted", listing.data[0])

    def test_rotation_replaces_secret_and_returns_new_value_once(self):
        created = self.client.post(
            "/api/webhooks/", self.payload, format="json"
        )
        self.assertEqual(created.status_code, 201)
        old_secret = created.data["signing_secret"]
        endpoint_id = created.data["id"]

        rotated = self.client.post(
            f"/api/webhooks/{endpoint_id}/rotate-signing-secret/",
            {},
            format="json",
        )

        self.assertEqual(rotated.status_code, 200)
        new_secret = rotated.data["signing_secret"]
        self.assertTrue(new_secret)
        self.assertNotEqual(old_secret, new_secret)

        endpoint = WebhookEndpoint.objects.get(pk=endpoint_id)
        self.assertEqual(
            decrypt_signing_secret(endpoint.signing_secret_encrypted),
            new_secret,
        )
        self.assertNotIn("signing_secret_encrypted", rotated.data)

        detail = self.client.get(f"/api/webhooks/{endpoint_id}/")
        self.assertEqual(detail.status_code, 200)
        self.assertNotIn("signing_secret", detail.data)

    def test_cannot_rotate_another_tenants_endpoint(self):
        other_tenant = Client.objects.create(
            client_no="signing-other-tenant",
            name="Other Signing Tenant",
            email="signing-other@example.com",
        )
        endpoint = WebhookEndpoint.objects.create(
            client=other_tenant,
            slug="foreign-signed-endpoint",
            name="Foreign Signed Endpoint",
            url="https://example.org/hooks",
            event_types=["order.created"],
        )

        response = self.client.post(
            f"/api/webhooks/{endpoint.pk}/rotate-signing-secret/",
            {},
            format="json",
        )

        self.assertEqual(response.status_code, 404)
        endpoint.refresh_from_db()
        self.assertEqual(endpoint.signing_secret_encrypted, "")


class WebhookSignatureVerificationTests(SimpleTestCase):
    secret = "test-signing-secret"
    timestamp = "1700000000"
    delivery_id = 42
    body = (
        b'{"event_id":7,"event_type":"order.created",'
        b'"payload":{"order_id":"ORD-1001"}}'
    )
    signature = (
        "v1=d0544f00c82995548532068635721227c911e3d017743ec1189ec86a6987b9d6"
    )
    now = 1700000000

    def verify(self, **overrides):
        values = {
            "secret": self.secret,
            "timestamp": self.timestamp,
            "delivery_id": self.delivery_id,
            "signature": self.signature,
            "body": self.body,
            "now": self.now,
        }
        values.update(overrides)
        return verify_webhook_signature(**values)

    def test_accepts_rust_worker_signature_vector(self):
        self.assertTrue(self.verify())

    def test_rejects_modified_body(self):
        self.assertFalse(self.verify(body=self.body + b" "))

    def test_rejects_wrong_secret(self):
        self.assertFalse(self.verify(secret="wrong-signing-secret"))

    def test_rejects_malformed_signatures(self):
        for signature in ("", "invalid", "v1=ABC", None):
            with self.subTest(signature=signature):
                self.assertFalse(self.verify(signature=signature))

    def test_rejects_stale_and_future_timestamps(self):
        self.assertFalse(self.verify(now=self.now + 301))
        self.assertFalse(self.verify(now=self.now - 301))

    def test_rejects_malformed_timestamp(self):
        for timestamp in ("", "-1", "1.5", "not-a-time"):
            with self.subTest(timestamp=timestamp):
                self.assertFalse(self.verify(timestamp=timestamp))

    def test_rejects_invalid_delivery_ids(self):
        for delivery_id in (0, -1, "0", "-2", "abc", "1.5"):
            with self.subTest(delivery_id=delivery_id):
                self.assertFalse(self.verify(delivery_id=delivery_id))

    def test_rejects_non_bytes_body(self):
        self.assertFalse(self.verify(body="not bytes"))

    def test_rejects_negative_tolerance(self):
        self.assertFalse(
            verify_webhook_signature(
                self.secret,
                self.timestamp,
                self.delivery_id,
                self.signature,
                self.body,
                now=self.now,
                tolerance_seconds=-1,
            )
        )

    def test_rejects_boolean_delivery_ids(self):
        for delivery_id in (True, False):
            with self.subTest(delivery_id=delivery_id):
                self.assertFalse(self.verify(delivery_id=delivery_id))

    def test_accepts_timestamp_at_tolerance_boundary(self):
        self.assertTrue(self.verify(now=self.now + 300))
        self.assertTrue(self.verify(now=self.now - 300))
        self.assertFalse(self.verify(now=self.now + 300.5))
        self.assertFalse(self.verify(now=self.now - 300.5))

    def test_rejects_invalid_time_arguments(self):
        for now in (True, "1700000000", float("inf"), float("nan")):
            with self.subTest(now=now):
                self.assertFalse(self.verify(now=now))

        for tolerance in (-1, True, "300", float("inf"), float("nan")):
            with self.subTest(tolerance=tolerance):
                self.assertFalse(
                    verify_webhook_signature(
                        self.secret,
                        self.timestamp,
                        self.delivery_id,
                        self.signature,
                        self.body,
                        now=self.now,
                        tolerance_seconds=tolerance,
                    )
                )

    def test_rejects_unencodable_secret(self):
        self.assertFalse(self.verify(secret="\ud800"))
