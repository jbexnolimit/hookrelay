import json
import uuid
from unittest.mock import patch

from cryptography.fernet import Fernet
from django.test import TestCase, override_settings
from rest_framework.test import APIClient

from apps.core.models import Client, ClientMembership, IntegrationCredential


@override_settings(
    GATEKEEPER_URL="http://127.0.0.1:8003",
    HOOKRELAY_CREDENTIAL_ENCRYPTION_KEY=Fernet.generate_key().decode("ascii"),
)
class WorkspaceAdminAPITests(TestCase):
    def setUp(self):
        self.api = APIClient()
        self.user_id = uuid.uuid4()
        self.token = "test-workspace-admin-token"

        self.workspace = Client.objects.create(
            client_no="workspace-admin-test",
            name="Workspace Admin Test",
            email="workspace-admin-test@example.com",
        )
        self.other_workspace = Client.objects.create(
            client_no="workspace-admin-other",
            name="Other Workspace",
            email="workspace-admin-other@example.com",
        )
        self.admin_membership = ClientMembership.objects.create(
            client=self.workspace,
            gatekeeper_user_id=self.user_id,
            role=ClientMembership.Role.ADMIN,
        )

        patcher = patch("apps.core.authentication.urlopen")
        self.mocked_urlopen = patcher.start()
        self.addCleanup(patcher.stop)
        response = self.mocked_urlopen.return_value.__enter__.return_value
        response.status = 200
        response.read.return_value = json.dumps({
            "id": str(self.user_id),
            "email": "workspace-admin@example.com",
            "is_active": True,
        }).encode()

        # Permission checks are separate from /api/auth/me identity checks.
        # Default to denied; platform-admin tests will explicitly grant access.
        self.auth_permission_patcher = patch(
            "apps.core.authentication.check_gatekeeper_permission",
            return_value=False,
        )
        self.auth_permission_patcher.start()
        self.addCleanup(self.auth_permission_patcher.stop)

        self.view_permission_patcher = patch(
            "apps.core.workspace_views.check_gatekeeper_permission",
            return_value=False,
        )
        self.view_permission_patcher.start()
        self.addCleanup(self.view_permission_patcher.stop)

        self.api.credentials(
            HTTP_AUTHORIZATION=f"Bearer {self.token}",
            HTTP_X_HOOKRELAY_CLIENT=str(self.workspace.pk),
        )
        self.memberships_url = (
            f"/api/clients/{self.workspace.pk}/memberships/"
        )
        self.credentials_url = (
            f"/api/clients/{self.workspace.pk}/credentials/"
        )

    def test_admin_can_list_workspace_memberships(self):
        response = self.api.get(self.memberships_url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.data), 1)
        self.assertEqual(
            response.data[0]["gatekeeper_user_id"],
            str(self.user_id),
        )

    def test_admin_can_grant_membership_in_workspace(self):
        new_user_id = uuid.uuid4()
        response = self.api.post(
            self.memberships_url,
            {
                "gatekeeper_user_id": str(new_user_id),
                "role": ClientMembership.Role.VIEWER,
            },
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.data["role"], ClientMembership.Role.VIEWER)
        self.assertTrue(response.data["is_active"])
        self.assertTrue(
            ClientMembership.objects.filter(
                client=self.workspace,
                gatekeeper_user_id=new_user_id,
                is_active=True,
            ).exists()
        )

    def test_admin_cannot_grant_identity_active_in_another_workspace(self):
        other_user_id = uuid.uuid4()
        ClientMembership.objects.create(
            client=self.other_workspace,
            gatekeeper_user_id=other_user_id,
            role=ClientMembership.Role.VIEWER,
        )

        response = self.api.post(
            self.memberships_url,
            {"gatekeeper_user_id": str(other_user_id)},
            format="json",
        )

        self.assertEqual(response.status_code, 400)
        self.assertEqual(
            ClientMembership.objects.filter(
                gatekeeper_user_id=other_user_id,
                is_active=True,
                client__is_active=True,
            ).count(),
            1,
        )

    def test_non_admin_cannot_manage_workspace(self):
        self.admin_membership.role = ClientMembership.Role.VIEWER
        self.admin_membership.save(update_fields=["role"])

        response = self.api.get(self.memberships_url)

        self.assertEqual(response.status_code, 403)

    def test_membership_from_another_workspace_is_not_accessible(self):
        other_membership = ClientMembership.objects.create(
            client=self.other_workspace,
            gatekeeper_user_id=uuid.uuid4(),
            role=ClientMembership.Role.VIEWER,
        )

        response = self.api.patch(
            f"{self.memberships_url}{other_membership.pk}/",
            {"role": ClientMembership.Role.OPERATOR},
            format="json",
        )

        self.assertEqual(response.status_code, 404)
        other_membership.refresh_from_db()
        self.assertEqual(other_membership.role, ClientMembership.Role.VIEWER)

    def test_last_active_admin_cannot_be_demoted_or_deactivated(self):
        for update in (
            {"role": ClientMembership.Role.VIEWER},
            {"is_active": False},
        ):
            response = self.api.patch(
                f"{self.memberships_url}{self.admin_membership.pk}/",
                update,
                format="json",
            )
            self.assertEqual(response.status_code, 400)

        self.admin_membership.refresh_from_db()
        self.assertEqual(self.admin_membership.role, ClientMembership.Role.ADMIN)
        self.assertTrue(self.admin_membership.is_active)

    def test_credential_plaintext_is_returned_on_issue_only(self):
        response = self.api.post(
            self.credentials_url,
            {"name": "Test integration"},
            format="json",
        )

        self.assertEqual(response.status_code, 201)
        self.assertIn("no-store", response["Cache-Control"])
        self.assertIn("private", response["Cache-Control"])
        self.assertEqual(response["Pragma"], "no-cache")
        token = response.data["token"]
        self.assertTrue(token.startswith("hr_live_"))
        self.assertIn("token_notice", response.data)

        credential = IntegrationCredential.objects.get(
            pk=response.data["id"]
        )
        self.assertEqual(credential.client_id, self.workspace.pk)
        self.assertNotEqual(credential.secret_hash, token)

        listing = self.api.get(self.credentials_url)
        self.assertEqual(listing.status_code, 200)
        self.assertEqual(len(listing.data), 1)
        self.assertNotIn("token", listing.data[0])
        self.assertNotIn("secret_hash", listing.data[0])

    def test_credential_from_another_workspace_cannot_be_revoked(self):
        other_credential = IntegrationCredential.objects.create(
            client=self.other_workspace,
            name="Other workspace integration",
            key_prefix="hr_live_test",
            secret_hash="a" * 64,
        )

        response = self.api.post(
            f"{self.credentials_url}{other_credential.pk}/revoke/",
            {},
            format="json",
        )

        self.assertEqual(response.status_code, 404)
        other_credential.refresh_from_db()
        self.assertTrue(other_credential.is_active)

    def test_admin_can_reveal_active_workspace_credential(self):
        issued = self.api.post(
            self.credentials_url,
            {"name": "Reveal test"},
            format="json",
        )
        self.assertEqual(issued.status_code, 201)
        token = issued.data["token"]
        credential_id = issued.data["id"]

        response = self.api.get(
            f"{self.credentials_url}{credential_id}/token/"
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["token"], token)
        self.assertIn("no-store", response["Cache-Control"])

        listing = self.api.get(self.credentials_url)
        self.assertEqual(listing.status_code, 200)
        self.assertNotIn("token", listing.data[0])
        self.assertNotIn("can_reveal", listing.data[0])

    def test_legacy_credential_cannot_be_revealed(self):
        credential = IntegrationCredential.objects.create(
            client=self.workspace,
            name="Legacy credential",
            key_prefix="hr_live_test",
            secret_hash="b" * 64,
        )

        response = self.api.get(
            f"{self.credentials_url}{credential.pk}/token/"
        )
        self.assertEqual(response.status_code, 409)

        listing = self.api.get(self.credentials_url)
        legacy_entry = next(
            item for item in listing.data if item["id"] == str(credential.pk)
        )
        self.assertNotIn("can_reveal", legacy_entry)

    def test_credential_token_cannot_be_revealed_from_another_workspace(self):
        issued = self.api.post(
            self.credentials_url,
            {"name": "Workspace scoped credential"},
            format="json",
        )
        self.assertEqual(issued.status_code, 201)

        response = self.api.get(
            f"/api/clients/{self.other_workspace.pk}/credentials/"
            f"{issued.data['id']}/token/",
            HTTP_X_HOOKRELAY_CLIENT=str(self.other_workspace.pk),
        )
        self.assertEqual(response.status_code, 403)
        self.assertNotIn("token", response.data)

    def test_non_admin_cannot_reveal_or_rotate_credentials(self):
        issued = self.api.post(
            self.credentials_url,
            {"name": "Role restricted credential"},
            format="json",
        )
        self.assertEqual(issued.status_code, 201)

        self.admin_membership.role = ClientMembership.Role.OPERATOR
        self.admin_membership.save(update_fields=["role"])

        token_url = f"{self.credentials_url}{issued.data['id']}/token/"
        rotate_url = f"{self.credentials_url}{issued.data['id']}/rotate/"

        self.assertEqual(self.api.get(token_url).status_code, 403)
        self.assertEqual(
            self.api.post(rotate_url, {}, format="json").status_code,
            403,
        )

    def test_platform_admin_can_manage_credentials_without_workspace_membership(self):
        # The user has a membership in self.workspace, but selects another
        # active workspace. Gatekeeper explicitly grants platform-admin access.
        selected_headers = {
            "HTTP_X_HOOKRELAY_CLIENT": str(self.other_workspace.pk),
        }
        with (
            patch(
                "apps.core.authentication.check_gatekeeper_permission",
                return_value=True,
            ) as auth_permission,
            patch(
                "apps.core.workspace_views.check_gatekeeper_permission",
                return_value=True,
            ),
        ):
            listing = self.api.get(
                f"/api/clients/{self.other_workspace.pk}/credentials/",
                **selected_headers,
            )
            self.assertEqual(listing.status_code, 200)

            created = self.api.post(
                f"/api/clients/{self.other_workspace.pk}/credentials/",
                {"name": "Platform-managed key"},
                format="json",
                **selected_headers,
            )
            self.assertEqual(created.status_code, 201)
            credential_id = created.data["id"]
            original_token = created.data["token"]

            revealed = self.api.get(
                f"/api/clients/{self.other_workspace.pk}/credentials/"
                f"{credential_id}/token/",
                **selected_headers,
            )
            self.assertEqual(revealed.status_code, 200)
            self.assertEqual(revealed.data["token"], original_token)

            rotated = self.api.post(
                f"/api/clients/{self.other_workspace.pk}/credentials/"
                f"{credential_id}/rotate/",
                {},
                format="json",
                **selected_headers,
            )
            self.assertEqual(rotated.status_code, 201)
            self.assertNotEqual(rotated.data["token"], original_token)

            revoked = self.api.post(
                f"/api/clients/{self.other_workspace.pk}/credentials/"
                f"{rotated.data['id']}/revoke/",
                {},
                format="json",
                **selected_headers,
            )
            self.assertEqual(revoked.status_code, 200)
            self.assertFalse(revoked.data["is_active"])

            # Platform-admin status does not grant workspace Team access.
            team_response = self.api.get(
                f"/api/clients/{self.other_workspace.pk}/memberships/",
                **selected_headers,
            )
            self.assertEqual(team_response.status_code, 403)


    def test_platform_admin_with_operator_membership_can_manage_credentials(self):
        # A regular membership must not bypass the platform-admin check.
        self.admin_membership.role = ClientMembership.Role.OPERATOR
        self.admin_membership.save(update_fields=["role"])

        denied = self.api.get(self.credentials_url)
        self.assertEqual(denied.status_code, 403)

        # Gatekeeper grants platform-admin permission for this identity.
        with patch(
            "apps.core.workspace_views.check_gatekeeper_permission",
            return_value=True,
        ):
            allowed = self.api.get(self.credentials_url)
            self.assertEqual(allowed.status_code, 200)

            created = self.api.post(
                self.credentials_url,
                {"name": "Platform admin key"},
                format="json",
            )
            self.assertEqual(created.status_code, 201)

        # Platform-admin permission does not elevate workspace Team access.
        team_response = self.api.get(self.memberships_url)
        self.assertEqual(team_response.status_code, 403)

    def test_rotation_revokes_only_the_selected_credential(self):
        first = self.api.post(
            self.credentials_url,
            {"name": "First credential"},
            format="json",
        )
        second = self.api.post(
            self.credentials_url,
            {"name": "Second credential"},
            format="json",
        )
        self.assertEqual(first.status_code, 201)
        self.assertEqual(second.status_code, 201)

        rotate_url = f"{self.credentials_url}{first.data['id']}/rotate/"
        rotated = self.api.post(rotate_url, {}, format="json")

        self.assertEqual(rotated.status_code, 201)
        self.assertTrue(rotated.data["token"].startswith("hr_live_"))
        self.assertIn("token_notice", rotated.data)
        self.assertIn("no-store", rotated["Cache-Control"])

        old_credential = IntegrationCredential.objects.get(pk=first.data["id"])
        unrelated_credential = IntegrationCredential.objects.get(
            pk=second.data["id"]
        )
        replacement = IntegrationCredential.objects.get(pk=rotated.data["id"])

        self.assertFalse(old_credential.is_active)
        self.assertIsNotNone(old_credential.revoked_at)
        self.assertTrue(unrelated_credential.is_active)
        self.assertIsNone(unrelated_credential.revoked_at)
        self.assertTrue(replacement.is_active)
        self.assertIsNone(replacement.revoked_at)
        self.assertTrue(replacement.encrypted_token)

        old_reveal = self.api.get(
            f"{self.credentials_url}{first.data['id']}/token/"
        )
        self.assertEqual(old_reveal.status_code, 404)

        new_reveal = self.api.get(
            f"{self.credentials_url}{replacement.pk}/token/"
        )
        self.assertEqual(new_reveal.status_code, 200)
        self.assertEqual(new_reveal.data["token"], rotated.data["token"])
