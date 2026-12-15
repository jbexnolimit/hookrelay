from django.urls import path

from apps.core.client_views import MyClientMembershipsView

urlpatterns = [
    path("me/", MyClientMembershipsView.as_view(), name="my-client-memberships"),
]
