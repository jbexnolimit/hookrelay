import uuid

from django.db import models


class Client(models.Model):
    """A tenant that owns HookRelay resources."""

    id = models.UUIDField(
        primary_key=True,
        default=uuid.uuid4,
        editable=False,
    )
    client_no = models.SlugField(max_length=50, unique=True)
    name = models.CharField(max_length=150)
    email = models.EmailField()
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["name"]

    def __str__(self):
        return f"{self.name} ({self.client_no})"


class ClientMembership(models.Model):
    """Maps one Gatekeeper identity to its HookRelay client."""

    class Role(models.TextChoices):
        ADMIN = "admin", "Admin"
        OPERATOR = "operator", "Operator"
        VIEWER = "viewer", "Viewer"

    client = models.ForeignKey(
        Client,
        on_delete=models.CASCADE,
        related_name="memberships",
    )
    gatekeeper_user_id = models.UUIDField()
    role = models.CharField(
        max_length=20,
        choices=Role.choices,
        default=Role.VIEWER,
    )
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["client__name", "gatekeeper_user_id"]
        constraints = [
            models.UniqueConstraint(
                fields=["client", "gatekeeper_user_id"],
                name="uniq_client_gatekeeper_user",
            ),
        ]
        indexes = [
            models.Index(
                fields=["client", "is_active"],
                name="membership_client_active_idx",
            ),
        ]

    def __str__(self):
        return f"{self.gatekeeper_user_id} → {self.client.client_no}"


class IntegrationCredential(models.Model):
    """Revocable machine credential owned by a single client."""

    id = models.UUIDField(
        primary_key=True,
        default=uuid.uuid4,
        editable=False,
    )
    client = models.ForeignKey(
        Client,
        on_delete=models.CASCADE,
        related_name="integration_credentials",
    )
    name = models.CharField(max_length=100)
    key_prefix = models.CharField(max_length=12, db_index=True)
    secret_hash = models.CharField(max_length=64, unique=True)
    encrypted_token = models.TextField(blank=True, default="")
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    last_used_at = models.DateTimeField(null=True, blank=True)
    revoked_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-created_at"]

    def __str__(self):
        return f"{self.name} ({self.client.client_no})"


class WorkerInstance(models.Model):
    """Last known heartbeat for a running HookRelay worker process."""

    instance_id = models.UUIDField(primary_key=True, editable=False)
    last_seen_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)
    kafka_status = models.CharField(max_length=20, default="unknown")
    consumer_lag = models.PositiveBigIntegerField(null=True, blank=True)
    assigned_partitions = models.PositiveIntegerField(null=True, blank=True)
    kafka_metrics_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ["-last_seen_at"]

    def __str__(self):
        return f"Worker {self.instance_id}"
