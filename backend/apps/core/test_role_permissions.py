import json
import uuid
from unittest.mock import patch

from django.test import TestCase, override_settings
from rest_framework.test import APIClient

from apps.core.models import Client, ClientMembership
from apps.deliveries.models import Delivery
from apps.events.models import Event
from apps.webhooks.models import WebhookEndpoint


@override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
class ClientRoleAPITests(TestCase):
    def setUp(self):
        self.api = APIClient()
        self.user_id = uuid.uuid4()
        self.token = "test-gatekeeper-role-token"

        self.tenant = Client.objects.create(
            client_no="role-permission-test",
            name="Role Permission Test",
            email="role-permission@example.com",
        )
        self.membership = ClientMembership.objects.create(
            client=self.tenant,
            gatekeeper_user_id=self.user_id,
            role=ClientMembership.Role.VIEWER,
        )

        # Simulate Gatekeeper's /api/auth/me response without requiring
        # a running Gatekeeper instance or exposing real credentials.
        self.gatekeeper_patch = patch(
            "apps.core.authentication.urlopen"
        )
        mocked_urlopen = self.gatekeeper_patch.start()
        self.addCleanup(self.gatekeeper_patch.stop)

        response = mocked_urlopen.return_value.__enter__.return_value
        response.status = 200
        response.read.return_value = json.dumps({
            "id": str(self.user_id),
            "email": "role-user@example.com",
            "is_active": True,
        }).encode()

        self.api.credentials(
            HTTP_AUTHORIZATION=f"Bearer {self.token}"
        )

        self.endpoint = WebhookEndpoint.objects.create(
            client=self.tenant,
            slug="role-test-endpoint",
            name="Role Test Endpoint",
            url="https://example.com/hooks/role-test",
            event_types=["order.created"],
            is_active=True,
        )

        event = Event.objects.create(
            client=self.tenant,
            event_type="order.created",
            payload={"order_id": "ROLE-TEST-001"},
        )
        self.failed_delivery = Delivery.objects.create(
            event=event,
            endpoint=self.endpoint,
            status=Delivery.Status.FAILED,
            attempt_count=4,
            max_attempts=5,
            last_error="Role permission test",
        )

    def test_viewer_can_read_but_cannot_write(self):
        list_response = self.api.get("/api/webhooks/")
        create_event_response = self.api.post(
            "/api/events/",
            {
                "event_type": "order.created",
                "payload": {"order_id": "VIEWER-001"},
            },
            format="json",
        )
        update_endpoint_response = self.api.patch(
            f"/api/webhooks/{self.endpoint.pk}/",
            {"name": "Viewer must not rename this"},
            format="json",
        )
        delete_endpoint_response = self.api.delete(
            f"/api/webhooks/{self.endpoint.pk}/"
        )
        retry_response = self.api.post(
            f"/api/deliveries/{self.failed_delivery.pk}/retry/",
            {},
            format="json",
        )

        self.assertEqual(list_response.status_code, 200)
        self.assertEqual(create_event_response.status_code, 403)
        self.assertEqual(update_endpoint_response.status_code, 403)
        self.assertEqual(delete_endpoint_response.status_code, 403)
        self.assertEqual(retry_response.status_code, 403)

        self.endpoint.refresh_from_db()
        self.failed_delivery.refresh_from_db()

        self.assertEqual(self.endpoint.name, "Role Test Endpoint")
        self.assertEqual(
            self.failed_delivery.status,
            Delivery.Status.FAILED,
        )
        self.assertEqual(
            Event.objects.filter(client=self.tenant).count(),
            1,
        )

    def test_platform_admin_can_delete_endpoint_in_another_workspace(self):
        other_workspace = Client.objects.create(
            client_no="platform-delete-empty",
            name="Platform Delete Empty Workspace",
            email="platform-delete-empty@example.com",
        )
        endpoint = WebhookEndpoint.objects.create(
            client=other_workspace,
            slug="empty-endpoint",
            name="Empty Endpoint",
            url="https://example.com/empty",
            event_types=["order.created"],
        )

        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=True,
        ) as permission_check:
            response = self.api.delete(
                f"/api/webhooks/{endpoint.pk}/",
                HTTP_X_HOOKRELAY_CLIENT=str(other_workspace.pk),
            )

        self.assertEqual(response.status_code, 204)
        self.assertFalse(
            WebhookEndpoint.objects.filter(pk=endpoint.pk).exists()
        )
        permission_check.assert_called_once_with(
            self.token, "hookrelay.platform_admin", self.user_id
        )

    def test_platform_admin_cannot_delete_endpoint_with_deliveries(self):
        other_workspace = Client.objects.create(
            client_no="platform-delete-has-deliveries",
            name="Platform Delete Has Deliveries",
            email="platform-delete-deliveries@example.com",
        )
        endpoint = WebhookEndpoint.objects.create(
            client=other_workspace,
            slug="endpoint-with-deliveries",
            name="Endpoint With Deliveries",
            url="https://example.com/has-deliveries",
            event_types=["order.created"],
        )
        event = Event.objects.create(
            client=other_workspace,
            event_type="order.created",
            payload={},
        )
        delivery = Delivery.objects.create(
            event=event,
            endpoint=endpoint,
            status=Delivery.Status.FAILED,
        )

        with patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=True,
        ):
            response = self.api.delete(
                f"/api/webhooks/{endpoint.pk}/",
                HTTP_X_HOOKRELAY_CLIENT=str(other_workspace.pk),
            )

        self.assertEqual(response.status_code, 409)
        self.assertTrue(
            WebhookEndpoint.objects.filter(pk=endpoint.pk).exists()
        )
        self.assertTrue(Delivery.objects.filter(pk=delivery.pk).exists())

    def assert_role_can_write(self, role):
        self.membership.role = role
        self.membership.save(update_fields=["role"])

        update_response = self.api.patch(
            f"/api/webhooks/{self.endpoint.pk}/",
            {"name": f"{role.title()} Updated Endpoint"},
            format="json",
        )
        self.assertEqual(update_response.status_code, 200)

        event_response = self.api.post(
            "/api/events/",
            {
                "event_type": "order.created",
                "payload": {"order_id": f"{role.upper()}-001"},
            },
            format="json",
        )
        self.assertEqual(event_response.status_code, 201)

        # Avoid invoking the actual queue integration in this permission
        # test. The API authorization and retry state transition still run.
        with patch("apps.deliveries.claims.enqueue_delivery_task"):
            retry_response = self.api.post(
                f"/api/deliveries/{self.failed_delivery.pk}/retry/",
                {},
                format="json",
            )

        self.assertEqual(retry_response.status_code, 202)

        self.failed_delivery.refresh_from_db()
        self.assertEqual(
            self.failed_delivery.status,
            Delivery.Status.PROCESSING,
        )

    def test_operator_can_write_within_assigned_client(self):
        self.assert_role_can_write(ClientMembership.Role.OPERATOR)

    def test_admin_can_write_within_assigned_client(self):
        self.assert_role_can_write(ClientMembership.Role.ADMIN)
