from rest_framework import serializers
from .models import Delivery, DeliveryAttempt
import uuid


class DeliveryAttemptSerializer(serializers.ModelSerializer):
    class Meta:
        model = DeliveryAttempt
        fields = [
            "id",
            "attempt_id",
            "delivery",
            "attempt_number",
            "result",
            "http_status_code",
            "response_time_ms",
            "response_body",
            "error_message",
            "attempted_at",
        ]
        read_only_fields = fields


class DeliverySerializer(serializers.ModelSerializer):
    event_type = serializers.CharField(source="event.event_type", read_only=True)
    endpoint_name = serializers.CharField(source="endpoint.name", read_only=True)
    endpoint_slug = serializers.CharField(source="endpoint.slug", read_only=True)

    class Meta:
        model = Delivery
        fields = [
            "id",
            "event",
            "event_type",
            "endpoint",
            "endpoint_name",
            "endpoint_slug",
            "status",
            "attempt_count",
            "max_attempts",
            "next_retry_at",
            "last_attempt_at",
            "delivered_at",
            "last_http_status",
            "last_error",
            "created_at",
            "updated_at",
        ]
        read_only_fields = fields

class DeliveryHeartbeatInputSerializer(serializers.Serializer):
    claim_token = serializers.UUIDField(required=True)


class DeliveryResultInputSerializer(serializers.Serializer):
    success = serializers.BooleanField()
    attempt_id = serializers.UUIDField(required=True)
    claim_token = serializers.UUIDField(required=True)
    http_status_code = serializers.IntegerField(
        required=False,
        allow_null=True,
        min_value=100,
        max_value=599,
    )

    response_time_ms = serializers.IntegerField(
        required=False,
        default=0,
        min_value=0,
    )

    response_body = serializers.CharField(
        required=False, allow_blank=True, default="", max_length=2000
    )
    error_message = serializers.CharField(
        required=False, allow_blank=True, default="", max_length=4000
    )

    def validate(self, attrs):
        success = attrs["success"]
        status_code = attrs.get("http_status_code")

        if success and (
            status_code is None or not 200 <= status_code < 300
        ):
            raise serializers.ValidationError({
                "http_status_code": "A successful delivery requires an HTTP 2xx status."
            })

        if not success and status_code is not None and 200 <= status_code < 300:
            raise serializers.ValidationError({
                "http_status_code": "A failed delivery cannot have an HTTP 2xx status."
            })

        return attrs