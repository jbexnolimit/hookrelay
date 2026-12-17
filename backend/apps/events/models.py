
from django.db import models


class Event(models.Model):
    client = models.ForeignKey(
        "core.Client",
        on_delete=models.PROTECT,
        related_name="events",
    )
    event_type = models.CharField(max_length=100, db_index=True)
    payload = models.JSONField(default=dict)

    # Optional key supplied by the client to identify a repeated request.
    idempotency_key = models.CharField(
        max_length=255,
        null=True,
        blank=True,
    )

    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at"]
        indexes = [
            models.Index(
                fields=["event_type", "created_at"],
                name="event_type_created_idx",
            ),
            models.Index(
                fields=["created_at"],
                name="event_created_at_idx",
            ),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["client", "idempotency_key"],
                condition=(
                    models.Q(idempotency_key__isnull=False)
                    & ~models.Q(idempotency_key="")
                ),
                name="event_client_idem_uniq",
            ),
        ]

    def __str__(self):
        return f"{self.event_type} #{self.pk}"
