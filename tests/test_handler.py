import json
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from handler import Delivery, LEASE_SECONDS, format_source, handler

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
        self.ses = Mock()
        self.delivery = Delivery(self.table, self.ses,
                                 format_source("sender@example.com", "OurCar Notification"),
                                 2_592_000, lambda: self.now)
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
        first, second, third = [call.kwargs for call in self.ses.send_email.call_args_list]
        for request in (first, second, third):
            self.assertEqual(request["Source"], "OurCar Notification <sender@example.com>")
            self.assertEqual(request["Destination"], {"ToAddresses": [RECIPIENT]})
        self.assertIn("MOCK-125", first["Message"]["Body"]["Text"]["Data"])
        self.assertIn("pronto para retirada", second["Message"]["Body"]["Text"]["Data"])
        self.assertIn("Veículo indisponível", third["Message"]["Body"]["Text"]["Data"])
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
        self.ses.send_email.assert_called_once()
        self.assertTrue(self.table.get_item.call_args.kwargs["ConsistentRead"])

    def test_partial_failure_releases_lease_and_redelivery_only_sends_failed_item(self):
        #arrange
        temporarily_failed = self.record("PAYMENT_CODE", "sqs-failed")
        healthy = self.record("ORDER_CANCELED", "sqs-healthy")
        self.ses.send_email.side_effect = [ServiceError("Throttling"), {}, {}]

        #act
        with self.assertLogs("handler", "WARNING") as logs:
            failures = self.run_batch(temporarily_failed, healthy)
        retry = self.run_batch(temporarily_failed, healthy)

        #assert
        self.assertEqual(failures, [{"itemIdentifier": "sqs-failed"}])
        self.assertEqual(retry, [])
        self.assertIn("SES SendEmail failed. code=Throttling", "\n".join(logs.output))
        self.assertNotIn(RECIPIENT, "".join(logs.output))
        self.assertNotIn("MOCK-125", "".join(logs.output))

        #verify
        self.assertEqual(self.ses.send_email.call_count, 3)

    def test_ambiguous_transport_failure_keeps_lease_until_it_can_be_reclaimed(self):
        #arrange
        item = self.record("READY_FOR_PICKUP")
        self.ses.send_email.side_effect = [TimeoutError(RECIPIENT), {}]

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
        self.assertEqual(self.ses.send_email.call_count, 2)

    def test_invalid_expired_and_permanently_rejected_items_are_acknowledged(self):
        #arrange
        invalid = self.record("READY_FOR_PICKUP", "invalid")
        invalid["body"] = invalid["body"].replace("READY_FOR_PICKUP", "UNKNOWN")
        expired = self.record("PAYMENT_CODE", "expired")
        expired["body"] = expired["body"].replace("2030-01-01", "2020-01-01")
        rejected = self.record("ORDER_CANCELED", "rejected")
        self.ses.send_email.side_effect = ServiceError("MessageRejected")

        #act
        with self.assertLogs("handler", "WARNING") as logs:
            failures = self.run_batch(invalid, expired, rejected, rejected)

        #assert
        self.assertEqual(failures, [])
        self.assertEqual({item["status"] for item in self.records.values()}, {"SKIPPED", "FAILED"})
        self.assertIn("SES SendEmail failed. code=MessageRejected", "\n".join(logs.output))
        self.assertNotIn(RECIPIENT, "".join(logs.output))

        #verify
        self.ses.send_email.assert_called_once()

    def test_remaining_time_defers_only_unprocessed_records(self):
        #arrange
        first = self.record("READY_FOR_PICKUP", "first")
        second = self.record("READY_FOR_PICKUP", "second")
        context = Mock()
        context.get_remaining_time_in_millis.side_effect = [10_000, 2_000]

        #act
        failures = self.run_batch(first, second, context=context)

        #assert
        self.assertEqual(failures, [{"itemIdentifier": "second"}])

        #verify
        self.ses.send_email.assert_called_once()

    def test_custom_display_name_is_encoded_and_header_injection_is_rejected(self):
        #arrange
        sender = "sender@example.com"

        #act
        custom = format_source(sender, "Notificação OurCar")
        with self.assertRaises(ValueError):
            format_source(sender, "OurCar\r\nBcc: private@example.com")

        #assert
        self.assertTrue(custom.startswith("=?utf-8?"))
        self.assertTrue(custom.endswith("<sender@example.com>"))
