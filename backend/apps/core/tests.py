import hashlib
import json
import uuid
from urllib.error import HTTPError, URLError
from unittest.mock import patch

from django.test import override_settings
from rest_framework.exceptions import PermissionDenied

from django.test import TestCase
from rest_framework.exceptions import AuthenticationFailed
from rest_framework.request import Request
from rest_framework.test import APIRequestFactory

from apps.core.authentication import (
    GatekeeperUnavailable,
    GatekeeperUserAuthentication,
    IntegrationCredentialAuthentication,
)
from apps.core.models import Client, ClientMembership, IntegrationCredential


class IntegrationCredentialAuthenticationTests(TestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.authentication = IntegrationCredentialAuthentication()
        self.client_record = Client.objects.create(
            client_no="credential-test",
            name="Credential Test Client",
            email="credential-test@example.com",
        )
        self.token = "hr_live_test_secret_for_authentication"
        self.credential = IntegrationCredential.objects.create(
            client=self.client_record,
            name="Test integration",
            key_prefix=self.token[:12],
            secret_hash=hashlib.sha256(self.token.encode("ascii")).hexdigest(),
        )

    def authenticate_token(self, token):
        raw_request = self.factory.get(
            "/api/events/",
            HTTP_AUTHORIZATION=f"Bearer {token}",
        )
        return self.authentication.authenticate(Request(raw_request))

    def test_valid_credential_returns_its_client_credential(self):
        user, credential = self.authenticate_token(self.token)

        self.assertTrue(user.is_anonymous)
        self.assertEqual(credential.pk, self.credential.pk)
        self.assertEqual(credential.client_id, self.client_record.pk)

    def test_missing_authorization_returns_none(self):
        request = Request(self.factory.get("/api/events/"))

        self.assertIsNone(self.authentication.authenticate(request))

    def test_invalid_secret_is_rejected(self):
        with self.assertRaises(AuthenticationFailed):
            self.authenticate_token("hr_live_wrong_secret")

    def test_revoked_credential_is_rejected(self):
        self.credential.is_active = False
        self.credential.save(update_fields=["is_active"])

        with self.assertRaises(AuthenticationFailed):
            self.authenticate_token(self.token)

    def test_inactive_client_credential_is_rejected(self):
        self.client_record.is_active = False
        self.client_record.save(update_fields=["is_active"])

        with self.assertRaises(AuthenticationFailed):
            self.authenticate_token(self.token)


class IntegrationCredentialIssuanceTests(TestCase):
    def setUp(self):
        self.client_record = Client.objects.create(
            client_no="issuance-test",
            name="Issuance Test Client",
            email="issuance-test@example.com",
        )

    def test_issuance_stores_hash_and_returns_plaintext_once(self):
        from apps.core.credentials import issue_integration_credential

        credential, token = issue_integration_credential(
            self.client_record,
            "ERP integration",
        )

        self.assertTrue(token.startswith("hr_live_"))
        self.assertEqual(credential.key_prefix, token[:12])
        self.assertEqual(
            credential.secret_hash,
            hashlib.sha256(token.encode("ascii")).hexdigest(),
        )
        self.assertNotEqual(credential.secret_hash, token)
        self.assertEqual(credential.client_id, self.client_record.pk)
        self.assertTrue(credential.is_active)
        self.assertIsNone(credential.revoked_at)

    def test_issuance_rejects_blank_name(self):
        from apps.core.credentials import issue_integration_credential

        with self.assertRaises(ValueError):
            issue_integration_credential(self.client_record, "   ")

        self.assertEqual(IntegrationCredential.objects.count(), 0)

class GatekeeperUserAuthenticationTests(TestCase):
    def setUp(self):
        self.factory = APIRequestFactory()
        self.authentication = GatekeeperUserAuthentication()
        self.client_record = Client.objects.create(
            client_no="gatekeeper-auth-test",
            name="Gatekeeper Auth Test",
            email="gatekeeper-auth@example.com",
        )
        self.user_id = uuid.uuid4()
        self.token = "test-gatekeeper-access-token"

        self.membership = ClientMembership.objects.create(
            client=self.client_record,
            gatekeeper_user_id=self.user_id,
            role=ClientMembership.Role.VIEWER,
        )

    def make_request(self, token=None):
        headers = {}
        if token is not None:
            headers["HTTP_AUTHORIZATION"] = f"Bearer {token}"
        raw_request = self.factory.get("/api/events/", **headers)
        return Request(raw_request)

    def mock_gatekeeper_identity(self, *, active=True, user_id=None):
        payload = {
            "id": str(user_id or self.user_id),
            "email": "person@example.com",
            "is_active": active,
        }
        response = patch("apps.core.authentication.urlopen")
        mocked_urlopen = response.start()
        self.addCleanup(response.stop)

        mocked_response = mocked_urlopen.return_value.__enter__.return_value
        mocked_response.status = 200
        mocked_response.read.return_value = json.dumps(payload).encode()
        return mocked_urlopen

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_valid_identity_returns_user_and_active_membership(self):
        mocked_urlopen = self.mock_gatekeeper_identity()

        user, membership = self.authentication.authenticate(
            self.make_request(self.token)
        )

        self.assertEqual(user.id, self.user_id)
        self.assertEqual(user.email, "person@example.com")
        self.assertTrue(user.is_authenticated)
        self.assertFalse(user.is_anonymous)
        self.assertEqual(membership.pk, self.membership.pk)

        called_request = mocked_urlopen.call_args.args[0]
        self.assertEqual(
            called_request.full_url,
            "http://127.0.0.1:8003/api/auth/me",
        )
        self.assertEqual(
            called_request.get_header("Authorization"),
            f"Bearer {self.token}",
        )
        self.assertEqual(mocked_urlopen.call_args.kwargs["timeout"], 2)

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_inactive_gatekeeper_user_is_rejected(self):
        from rest_framework.exceptions import AuthenticationFailed

        self.mock_gatekeeper_identity(active=False)

        with self.assertRaises(AuthenticationFailed):
            self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_user_without_membership_is_denied(self):
        self.mock_gatekeeper_identity(user_id=uuid.uuid4())

        with self.assertRaises(PermissionDenied):
            self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_inactive_membership_is_denied(self):
        self.membership.is_active = False
        self.membership.save(update_fields=["is_active"])
        self.mock_gatekeeper_identity()

        with self.assertRaises(PermissionDenied):
            self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_inactive_client_is_denied(self):
        self.client_record.is_active = False
        self.client_record.save(update_fields=["is_active"])
        self.mock_gatekeeper_identity()

        with self.assertRaises(PermissionDenied):
            self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_gatekeeper_rejecting_token_returns_authentication_failure(self):
        from rest_framework.exceptions import AuthenticationFailed

        with patch(
            "apps.core.authentication.urlopen",
            side_effect=HTTPError(
                "http://127.0.0.1:8003/api/auth/me",
                401,
                "Unauthorized",
                {},
                None,
            ),
        ):
            with self.assertRaises(AuthenticationFailed):
                self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="http://127.0.0.1:8003")
    def test_gatekeeper_outage_fails_closed(self):
        with patch(
            "apps.core.authentication.urlopen",
            side_effect=URLError("connection unavailable"),
        ):
            with self.assertRaises(GatekeeperUnavailable):
                self.authentication.authenticate(self.make_request(self.token))

    @override_settings(GATEKEEPER_URL="")
    def test_missing_gatekeeper_url_fails_closed(self):
        with self.assertRaises(GatekeeperUnavailable):
            self.authentication.authenticate(self.make_request(self.token))

    def test_machine_token_is_left_for_integration_authentication(self):
        result = self.authentication.authenticate(
            self.make_request("hr_live_example_machine_token")
        )
        self.assertIsNone(result)

    def test_missing_authorization_returns_none(self):
        self.assertIsNone(
            self.authentication.authenticate(self.make_request())
        )
