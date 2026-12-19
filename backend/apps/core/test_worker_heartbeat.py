import uuid
from datetime import timedelta

from django.test import override_settings
from django.utils import timezone
from rest_framework.test import APITestCase

from apps.core.models import WorkerInstance


TEST_SECRET = "test-worker-secret-" + ("x" * 40)


@override_settings(HOOKRELAY_WORKER_SECRET=TEST_SECRET)
class WorkerInstanceHeartbeatTests(APITestCase):
    url = "/api/worker/heartbeat/"

    def setUp(self):
        self.instance_id = uuid.uuid4()
        self.client.credentials(
            HTTP_X_HOOKRELAY_WORKER_SECRET=TEST_SECRET
        )

    def test_heartbeat_creates_worker_instance(self):
        response = self.client.post(
            self.url, {"instance_id": str(self.instance_id)}, format="json"
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data["status"], "ok")
        worker = WorkerInstance.objects.get(pk=self.instance_id)
        self.assertLessEqual(
            abs((timezone.now() - worker.last_seen_at).total_seconds()), 5
        )

    def test_heartbeat_updates_existing_worker_instance(self):
        previous = timezone.now() - timedelta(minutes=2)
        WorkerInstance.objects.create(
            instance_id=self.instance_id, last_seen_at=previous
        )

        response = self.client.post(
            self.url, {"instance_id": str(self.instance_id)}, format="json"
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(WorkerInstance.objects.count(), 1)
        self.assertGreater(
            WorkerInstance.objects.get(pk=self.instance_id).last_seen_at,
            previous,
        )

    def test_heartbeat_records_valid_kafka_telemetry(self):
        response = self.client.post(
            self.url,
            {
                "instance_id": str(self.instance_id),
                "kafka_status": "healthy",
                "consumer_lag": 7,
                "assigned_partitions": 2,
            },
            format="json",
        )
        self.assertEqual(response.status_code, 200)
        worker = WorkerInstance.objects.get(pk=self.instance_id)
        self.assertEqual(worker.kafka_status, "healthy")
        self.assertEqual(worker.consumer_lag, 7)
        self.assertEqual(worker.assigned_partitions, 2)
        self.assertIsNotNone(worker.kafka_metrics_at)

    def test_heartbeat_rejects_invalid_healthy_kafka_telemetry(self):
        for lag, partitions in [(-1, 1), (True, 1), (0, 0), (0, None)]:
            with self.subTest(lag=lag, partitions=partitions):
                response = self.client.post(
                    self.url,
                    {
                        "instance_id": str(self.instance_id),
                        "kafka_status": "healthy",
                        "consumer_lag": lag,
                        "assigned_partitions": partitions,
                    },
                    format="json",
                )
                self.assertEqual(response.status_code, 400)

    def test_unavailable_telemetry_clears_old_lag(self):
        WorkerInstance.objects.create(
            instance_id=self.instance_id,
            last_seen_at=timezone.now(),
            kafka_status="healthy",
            consumer_lag=4,
            assigned_partitions=1,
            kafka_metrics_at=timezone.now(),
        )
        response = self.client.post(
            self.url,
            {
                "instance_id": str(self.instance_id),
                "kafka_status": "unavailable",
            },
            format="json",
        )
        self.assertEqual(response.status_code, 200)
        worker = WorkerInstance.objects.get(pk=self.instance_id)
        self.assertEqual(worker.kafka_status, "unavailable")
        self.assertIsNone(worker.consumer_lag)
        self.assertIsNone(worker.assigned_partitions)
        self.assertIsNotNone(worker.kafka_metrics_at)

    def test_legacy_heartbeat_preserves_existing_telemetry(self):
        WorkerInstance.objects.create(
            instance_id=self.instance_id,
            last_seen_at=timezone.now() - timedelta(minutes=2),
            kafka_status="healthy",
            consumer_lag=4,
            assigned_partitions=1,
            kafka_metrics_at=timezone.now(),
        )
        response = self.client.post(
            self.url, {"instance_id": str(self.instance_id)}, format="json"
        )
        self.assertEqual(response.status_code, 200)
        worker = WorkerInstance.objects.get(pk=self.instance_id)
        self.assertEqual(worker.kafka_status, "healthy")
        self.assertEqual(worker.consumer_lag, 4)

    def test_missing_secret_is_rejected(self):
        self.client.credentials()
        response = self.client.post(
            self.url, {"instance_id": str(self.instance_id)}, format="json"
        )
        self.assertEqual(response.status_code, 403)

    def test_invalid_secret_is_rejected(self):
        self.client.credentials(
            HTTP_X_HOOKRELAY_WORKER_SECRET="wrong-secret"
        )
        response = self.client.post(
            self.url, {"instance_id": str(self.instance_id)}, format="json"
        )
        self.assertEqual(response.status_code, 403)

    def test_invalid_instance_id_is_rejected(self):
        response = self.client.post(
            self.url, {"instance_id": "not-a-uuid"}, format="json"
        )
        self.assertEqual(response.status_code, 400)
