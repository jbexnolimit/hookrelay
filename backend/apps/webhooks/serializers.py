from urllib.parse import urlsplit

from rest_framework import serializers

from .models import WebhookEndpoint


class WebhookEndpointSerializer(serializers.ModelSerializer):
    url = serializers.CharField(max_length=1000)
    event_types = serializers.ListField(
        child=serializers.CharField(max_length=100, allow_blank=False),
        allow_empty=True,
    )

    class Meta:
        model = WebhookEndpoint
        fields = [
            "id",
            "slug",
            "name",
            "url",
            "event_types",
            "is_active",
            "created_at",
            "updated_at",
        ]
        read_only_fields = ["id", "created_at", "updated_at"]

    def validate_url(self, value):
        from django.conf import settings
        import ipaddress

        try:
            parsed = urlsplit(value)
            scheme = parsed.scheme.lower()
            hostname = parsed.hostname
            # Accessing .port also validates malformed port syntax.
            parsed.port
        except ValueError:
            raise serializers.ValidationError("The destination URL is malformed.")

        if scheme not in {"http", "https"}:
            raise serializers.ValidationError(
                "The destination URL must use HTTP or HTTPS."
            )

        if not hostname:
            raise serializers.ValidationError(
                "The destination URL must include a hostname."
            )

        normalized_hostname = hostname.rstrip(".").lower()
        if not settings.DEBUG and (
            normalized_hostname == "localhost"
            or normalized_hostname.endswith(".localhost")
            or normalized_hostname.endswith(".local")
            or normalized_hostname.endswith(".internal")
        ):
            raise serializers.ValidationError(
                "Local and internal hostnames are not allowed as production destinations."
            )

        if parsed.username is not None or parsed.password is not None:
            raise serializers.ValidationError(
                "The destination URL must not contain embedded credentials."
            )

        # In production, reject non-public IP literals. DEBUG is a local
        # development exception only; the worker must enforce its own policy.
        try:
            address = ipaddress.ip_address(hostname)
        except ValueError:
            address = None

        if address is not None and not address.is_global and not settings.DEBUG:
            raise serializers.ValidationError(
                "The destination IP address must be publicly routable."
            )

        return value

    def validate_event_types(self, value):
        if len(value) != len(set(value)):
            raise serializers.ValidationError(
                "Event types must not contain duplicates."
            )
        return value
