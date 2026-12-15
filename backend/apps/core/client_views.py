from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from rest_framework.views import APIView

from apps.core.authentication import GatekeeperIdentityAuthentication
from apps.core.models import ClientMembership


class MyClientMembershipsView(APIView):
    """List only the authenticated user's active HookRelay memberships."""

    authentication_classes = [GatekeeperIdentityAuthentication]
    permission_classes = [IsAuthenticated]

    def get(self, request):
        memberships = (
            ClientMembership.objects.filter(
                gatekeeper_user_id=request.user.id,
                is_active=True,
                client__is_active=True,
            )
            .select_related("client")
            .order_by("client__name", "client_id")
        )
        return Response([
            {
                "membership_id": membership.pk,
                "client_id": str(membership.client_id),
                "client_no": membership.client.client_no,
                "name": membership.client.name,
                "role": membership.role,
            }
            for membership in memberships
        ])
