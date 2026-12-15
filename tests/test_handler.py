import json
import os
import smtplib
import unittest
from unittest.mock import MagicMock, Mock, patch
from uuid import uuid4

from handler import Delivery, LEASE_SECONDS, handler, smtp_settings

RECIPIENT = "private-buyer@example.com"
NOW = 1_765_000_000


class ServiceError(Exception):
    def __init__(self, code):
        super().__init__(RECIPIENT)
        self.response = {"Error": {"Code": code}}


class HandlerTest(unittest.TestCase):
    def setUp(self):
        self.records = {}
        self.now = NOW
        self.table = Mock()
        self.table.put_item.side_effect = self.put_item
        self.table.get_item.side_effect = self.get_item
        self.table.update_item.side_effect = self.update_item
        smtp_settings.cache_clear()
        self.addCleanup(smtp_settings.cache_clear)
        self.secret = Mock()
        self.secret.get_secret_value.return_value = {"SecretString": json.dumps({
            "smtp_user": "sender@example.com", "smtp_password": "app-password"})}
        self.sdk = Mock()
        self.sdk.client.return_value = self.secret
        self.connection = MagicMock()
        self.smtp = self.connection.return_value.__enter__.return_value
        for context in (patch.dict("sys.modules", {"boto3": self.sdk}),
                        patch.dict(os.environ, {}, clear=True),
                        patch("handler.smtplib.SMTP", self.connection)):
            context.start()
            self.addCleanup(context.stop)
        self.delivery = Delivery(self.table, 2_592_000, lambda: self.now)
        service = patch("handler.delivery_service", return_value=self.delivery)
        service.start()
        self.addCleanup(service.stop)

    def put_item(self, **params):
        item = params["Item"]
        if item["messageId"] in self.records:
            raise ServiceError("ConditionalCheckFailedException")
        self.records[item["messageId"]] = item.copy()

    def get_item(self, **params):
        return {"Item": self.records[params["Key"]["messageId"]].copy()}

    def update_item(self, **params):
        item = self.records[params["Key"]["messageId"]]
        values = params["ExpressionAttributeValues"]
        if ":next" in values:
            if item["status"] != "PENDING" or item["owner"] != values[":owner"]:
                raise ServiceError("ConditionalCheckFailedException")
            item["status"] = values[":next"]
        else:
            if item["status"] != "PENDING" or item["leaseUntil"] > values[":now"]:
                raise ServiceError("ConditionalCheckFailedException")
            item["owner"] = values[":owner"]
        item["leaseUntil"] = values[":lease"]
        item["expiresAt"] = values[":expires"]

    def record(self, template, sqs_id="sqs-1", event_id=None):
        payment = template == "PAYMENT_CODE"
        details = {
            "PAYMENT_CODE": {"paymentId": str(uuid4()), "paymentCode": "MOCK-125",
                             "paymentUrl": "https://payments.example.com/p/code", "expiresAt": "2030-01-01T00:00:00Z"},
            "READY_FOR_PICKUP": {},
            "ORDER_CANCELED": {"reason": "VEHICLE_UNAVAILABLE"},
        }[template]
        return {"messageId": sqs_id, "body": json.dumps({
            "schemaVersion": 1, "messageId": event_id or str(uuid4()), "sagaId": str(uuid4()),
            "correlationId": str(uuid4()), "timestamp": "2026-12-09T15:00:00.123456789Z",
            "commandType": "SendEmail", "sagaVersion": 3,
            "source": "ourcar-shop-payment-service" if payment else "ourcar-shop-orchestrator",
            "payload": {"orderId": str(uuid4()), "buyerId": str(uuid4()), "buyerEmail": RECIPIENT,
                        "template": template, "templateData": details},
        })}

    def run_batch(self, *records, context=None):
        return handler({"Records": records}, context)["batchItemFailures"]

    def test_sends_all_templates_and_formats_source(self):
        #arrange
        code = self.record("PAYMENT_CODE", "code")
        pickup = self.record("READY_FOR_PICKUP", "pickup")
        canceled = self.record("ORDER_CANCELED", "cancel")

        #act
        failures = self.run_batch(code, pickup, canceled)

        #assert
        self.assertEqual(failures, [])
        self.assertEqual({item["status"] for item in self.records.values()}, {"SENT"})
        self.assertEqual({item["expiresAt"] for item in self.records.values()}, {NOW + 2_592_000})

        #verify
        first, second, third = [entry.args[0] for entry in self.smtp.send_message.call_args_list]
        for message in (first, second, third):
            self.assertEqual(message["From"], "sender@example.com")
            self.assertEqual(message["To"], RECIPIENT)
            self.assertEqual(message.get_content_charset(), "utf-8")
        self.assertIn("MOCK-125", first.get_content())
        self.assertIn("pronto para retirada", second.get_content())
        self.assertIn("Veículo indisponível", third.get_content())
        self.assertEqual(first["Subject"], "OurCar | Código de pagamento")
        self.connection.assert_called_with("smtp.gmail.com", 587, timeout=10)
        self.assertEqual([item[0] for item in self.smtp.method_calls[:5]],
                         ["ehlo", "starttls", "ehlo", "login", "send_message"])
        self.assertTrue(self.smtp.starttls.call_args.kwargs["context"].check_hostname)
        self.smtp.login.assert_called_with("sender@example.com", "app-password")
        self.sdk.client.assert_called_once_with("secretsmanager", region_name=None)
        self.secret.get_secret_value.assert_called_once_with(SecretId="ourcar-shop/prod/notification-smtp")
        self.assertEqual(self.table.put_item.call_args.kwargs["ConditionExpression"],
                         "attribute_not_exists(messageId)")

    def test_duplicate_uses_envelope_id_not_sqs_id(self):
        #arrange
        original = self.record("READY_FOR_PICKUP")
        repeated = dict(original, messageId="sqs-redelivery")

        #act
        failures = self.run_batch(original, repeated)

        #assert
        self.assertEqual(failures, [])

        #verify
        self.smtp.send_message.assert_called_once()
        self.assertTrue(self.table.get_item.call_args.kwargs["ConsistentRead"])

    def test_partial_failure_releases_lease_and_redelivery_only_sends_failed_item(self):
        #arrange
        temporarily_failed = self.record("PAYMENT_CODE", "sqs-failed")
        healthy = self.record("ORDER_CANCELED", "sqs-healthy")
        self.smtp.send_message.side_effect = [smtplib.SMTPDataError(451, RECIPIENT.encode()), {}, {}]

        #act
        with self.assertLogs("handler", "WARNING") as logs:
            failures = self.run_batch(temporarily_failed, healthy)
        retry = self.run_batch(temporarily_failed, healthy)

        #assert
        self.assertEqual(failures, [{"itemIdentifier": "sqs-failed"}])
        self.assertEqual(retry, [])
        self.assertIn("SMTP request rejected.", "\n".join(logs.output))
        self.assertNotIn(RECIPIENT, "".join(logs.output))
        self.assertNotIn("MOCK-125", "".join(logs.output))

        #verify
        self.assertEqual(self.smtp.send_message.call_count, 3)

    def test_ambiguous_transport_failure_keeps_lease_until_it_can_be_reclaimed(self):
        #arrange
        item = self.record("READY_FOR_PICKUP")
        self.smtp.send_message.side_effect = [TimeoutError(RECIPIENT), {}]

        #act
        failures = self.run_batch(item)
        busy = self.run_batch(item)
        self.now += LEASE_SECONDS + 1
        retry = self.run_batch(item)

        #assert
        self.assertEqual(failures, [{"itemIdentifier": "sqs-1"}])
        self.assertEqual(busy, failures)
        self.assertEqual(retry, [])

        #verify
        self.assertEqual(self.smtp.send_message.call_count, 2)

    def test_invalid_and_expired_items_are_acknowledged(self):
        #arrange
        invalid = self.record("READY_FOR_PICKUP", "invalid")
        invalid["body"] = invalid["body"].replace("READY_FOR_PICKUP", "UNKNOWN")
        expired = self.record("PAYMENT_CODE", "expired")
        expired["body"] = expired["body"].replace("2030-01-01", "2020-01-01")
        with self.assertLogs("handler", "WARNING"):
            self.assertEqual(self.run_batch(invalid, expired), [])
        self.assertEqual({item["status"] for item in self.records.values()}, {"SKIPPED"})
        self.connection.assert_not_called()

    def test_remaining_time_defers_only_unprocessed_records(self):
        #arrange
        first = self.record("READY_FOR_PICKUP", "first")
        second = self.record("READY_FOR_PICKUP", "second")
        context = Mock()
        context.get_remaining_time_in_millis.side_effect = [45_000, 2_000]

        #act
        failures = self.run_batch(first, second, context=context)

        #assert
        self.assertEqual(failures, [{"itemIdentifier": "second"}])

        #verify
        self.smtp.send_message.assert_called_once()

    def test_aliases_and_endpoint_override(self):
        os.environ["SMTP_SECRET_ID"] = "custom"
        for key in ("username", "user"):
            smtp_settings.cache_clear()
            self.secret.get_secret_value.return_value = {"SecretString": json.dumps({
                key: "alternate@example.com", "password": "test", "smtp_port": "2525",
                "smtp_host": "smtp.example.com"})}
            self.assertEqual(self.run_batch(self.record("READY_FOR_PICKUP")), [])
            self.secret.get_secret_value.assert_called_with(SecretId="custom")
            self.connection.assert_called_with("smtp.example.com", 2525, timeout=10)
            self.smtp.login.assert_called_with("alternate@example.com", "test")
            self.assertEqual(self.smtp.send_message.call_args.args[0]["From"], "alternate@example.com")

    def test_authentication_failure_clears_cache_and_redacts_logs(self):
        item = self.record("PAYMENT_CODE")
        self.smtp.login.side_effect = [smtplib.SMTPAuthenticationError(
            535, f"{RECIPIENT} app-password MOCK-125 https://payments.example.com".encode()), None]
        with self.assertLogs("handler", "WARNING") as logs:
            self.assertEqual(self.run_batch(item), [{"itemIdentifier": "sqs-1"}])
        for value in (RECIPIENT, "app-password", "MOCK-125", "https://"):
            self.assertNotIn(value, "".join(logs.output))
        self.smtp.send_message.assert_not_called()
        self.assertEqual(self.run_batch(item), [])
        self.assertEqual(self.secret.get_secret_value.call_count, 2)

    def test_tls_failure_prevents_login_and_retries(self):
        self.smtp.starttls.side_effect = smtplib.SMTPNotSupportedError(RECIPIENT)
        with self.assertLogs("handler", "WARNING") as logs:
            self.assertEqual(self.run_batch(self.record("ORDER_CANCELED")), [{"itemIdentifier": "sqs-1"}])
        self.assertNotIn(RECIPIENT, "".join(logs.output))
        self.smtp.login.assert_not_called()

    def test_secret_or_connection_failure_is_retried(self):
        for failure in (self.secret.get_secret_value, self.connection):
            failure.side_effect = OSError(RECIPIENT)
            with self.assertLogs("handler", "WARNING") as logs:
                self.assertEqual(self.run_batch(self.record("READY_FOR_PICKUP")), [{"itemIdentifier": "sqs-1"}])
            self.assertNotIn(RECIPIENT, "".join(logs.output))
            failure.side_effect = None
        self.smtp.send_message.assert_not_called()
