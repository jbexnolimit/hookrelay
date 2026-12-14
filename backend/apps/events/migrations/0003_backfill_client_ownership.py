from django.db import migrations


LEGACY_CLIENT_NO = "legacy-default"


def assign_legacy_client(apps, schema_editor):
    Client = apps.get_model("core", "Client")
    Event = apps.get_model("events", "Event")
    WebhookEndpoint = apps.get_model("webhooks", "WebhookEndpoint")

    database = schema_editor.connection.alias

    client, _ = Client.objects.using(database).get_or_create(
        client_no=LEGACY_CLIENT_NO,
        defaults={
            "name": "Legacy Default Tenant",
            "email": "legacy-default@invalid.example",
            "is_active": True,
        },
    )

    # Preserve any ownership already assigned to a record.
    WebhookEndpoint.objects.using(database).filter(
        client__isnull=True
    ).update(client_id=client.pk)

    Event.objects.using(database).filter(
        client__isnull=True
    ).update(client_id=client.pk)


class Migration(migrations.Migration):
    atomic = True

    dependencies = [
        ("core", "0001_initial"),
        ("events", "0002_event_client"),
        ("webhooks", "0002_webhookendpoint_client"),
    ]

    operations = [
        migrations.RunPython(
            assign_legacy_client,
            reverse_code=migrations.RunPython.noop,
        ),
    ]
