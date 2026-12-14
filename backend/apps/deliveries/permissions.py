import secrets

from django.conf import settings
from rest_framework.permissions import BasePermission


class WorkerSecretPermission(BasePermission):
    """Authenticate internal Rust worker callbacks with a dedicated secret."""

    message = "Valid worker credentials are required."

    def has_permission(self, request, view):
        expected = settings.HOOKRELAY_WORKER_SECRET
        supplied = request.headers.get("X-HookRelay-Worker-Secret", "")

        if not isinstance(expected, str) or len(expected.strip()) < 32:
            return False

        if not isinstance(supplied, str) or not supplied:
            return False

        return secrets.compare_digest(supplied, expected)
