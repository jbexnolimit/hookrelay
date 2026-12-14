import hashlib

from django.test import TestCase
from rest_framework.exceptions import AuthenticationFailed
from rest_framework.request import Request
from rest_framework.test import APIRequestFactory

from apps.core.authentication import IntegrationCredentialAuthentication
from apps.core.models import Client, IntegrationCredential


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
