from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("core", "0005_workerinstance_assigned_partitions_and_more"),
    ]

    operations = [
        migrations.AddField(
            model_name="integrationcredential",
            name="encrypted_token",
            field=models.TextField(blank=True, default=""),
        ),
    ]
