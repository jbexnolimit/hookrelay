from django.urls import path

from apps.core.client_views import MyClientMembershipsView
from apps.core.workspace_views import (
    WorkspaceCredentialListCreateView,
    WorkspaceCredentialRotateView,
    WorkspaceCredentialTokenView,
    WorkspaceCredentialRevokeView,
    WorkspaceMembershipDetailView,
    WorkspaceMembershipListCreateView,
)

urlpatterns = [
    path("me/", MyClientMembershipsView.as_view(), name="my-client-memberships"),
    path(
        "<uuid:client_id>/memberships/",
        WorkspaceMembershipListCreateView.as_view(),
        name="workspace-memberships",
    ),
    path(
        "<uuid:client_id>/memberships/<int:membership_id>/",
        WorkspaceMembershipDetailView.as_view(),
        name="workspace-membership-detail",
    ),
    path(
        "<uuid:client_id>/credentials/",
        WorkspaceCredentialListCreateView.as_view(),
        name="workspace-credentials",
    ),
    path(
        "<uuid:client_id>/credentials/<uuid:credential_id>/token/",
        WorkspaceCredentialTokenView.as_view(),
        name="workspace-credential-token",
    ),
    path(
        "<uuid:client_id>/credentials/<uuid:credential_id>/rotate/",
        WorkspaceCredentialRotateView.as_view(),
        name="workspace-credential-rotate",
    ),
    path(
        "<uuid:client_id>/credentials/<uuid:credential_id>/revoke/",
        WorkspaceCredentialRevokeView.as_view(),
        name="workspace-credential-revoke",
    ),
]
