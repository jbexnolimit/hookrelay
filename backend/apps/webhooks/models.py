from django.db import models

# Create your models here.
class WebhookEndpoint(models.Model):
    client = models.ForeignKey(
        "core.Client",
        on_delete=models.PROTECT,
        related_name="webhook_endpoints",
    )
    slug = models.SlugField(max_length=80)
    name = models.CharField(max_length=120)
    url = models.URLField(max_length=1000)
    event_types = models.JSONField(default=list)
    is_active = models.BooleanField(default=True)
    signing_secret_encrypted = models.TextField(blank=True, default="")

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["name"]
        indexes = [
            models.Index(
                fields=["is_active", "name"],
                name="webhook_active_name_idx",
            ),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["client", "slug"],
                name="webhook_client_slug_uniq",
            ),
        ]

    def __str__(self):
        return self.name