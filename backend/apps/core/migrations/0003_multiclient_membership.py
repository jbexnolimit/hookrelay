from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("core", "0002_integrationcredential"),
    ]

    operations = [
        migrations.AlterField(
            model_name="clientmembership",
            name="gatekeeper_user_id",
            field=models.UUIDField(),
        ),
        migrations.AddConstraint(
            model_name="clientmembership",
            constraint=models.UniqueConstraint(
                fields=("client", "gatekeeper_user_id"),
                name="uniq_client_gatekeeper_user",
            ),
        ),
    ]
