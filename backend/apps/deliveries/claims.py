import uuid

from django.utils import timezone

from .models import Delivery
from .outbox import enqueue_delivery_task


def claim_delivery_for_publication(delivery, *, clear_retry_state=False):
    """Claim a delivery and enqueue its publication intent in the caller's transaction."""
    claim_token = uuid.uuid4()
    delivery.status = Delivery.Status.PROCESSING
    delivery.claim_token = claim_token
    delivery.worker_heartbeat_at = timezone.now()

    update_fields = [
        "status",
        "claim_token",
        "worker_heartbeat_at",
        "updated_at",
    ]

    if clear_retry_state:
        delivery.next_retry_at = None
        delivery.last_error = ""
        update_fields.extend(["next_retry_at", "last_error"])

    delivery.save(update_fields=update_fields)
    enqueue_delivery_task(delivery, claim_token)
    return claim_token
