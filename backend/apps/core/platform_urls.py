from django.urls import path

from apps.core.platform_health import PlatformHealthView

from apps.core.platform_views import (
    PlatformClientDetailView,
    PlatformClientListCreateView,
    PlatformCredentialListCreateView,
    PlatformCredentialRevokeView,
    PlatformMembershipDetailView,
    PlatformMembershipListCreateView,
)

urlpatterns = [
    path("health/", PlatformHealthView.as_view(), name="platform-health"),
    path("clients/", PlatformClientListCreateView.as_view(), name="platform-clients"),
    path(
        "clients/<uuid:client_id>/",
        PlatformClientDetailView.as_view(),
        name="platform-client-detail",
    ),
    path(
        "clients/<uuid:client_id>/memberships/",
        PlatformMembershipListCreateView.as_view(),
        name="platform-client-memberships",
    ),
    path(
        "clients/<uuid:client_id>/memberships/<int:membership_id>/",
        PlatformMembershipDetailView.as_view(),
        name="platform-client-membership-detail",
    ),
    path(
        "clients/<uuid:client_id>/credentials/",
        PlatformCredentialListCreateView.as_view(),
        name="platform-client-credentials",
    ),
    path(
        "clients/<uuid:client_id>/credentials/<uuid:credential_id>/revoke/",
        PlatformCredentialRevokeView.as_view(),
        name="platform-client-credential-revoke",
    ),
]
