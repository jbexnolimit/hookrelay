from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("webhooks", "0003_alter_webhookendpoint_client_and_more"),
    ]

    operations = [
        migrations.AddField(
            model_name="webhookendpoint",
            name="signing_secret_encrypted",
            field=models.TextField(blank=True, default=""),
        ),
    ]
