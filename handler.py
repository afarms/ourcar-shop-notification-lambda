"""SQS notification handler for the Python 3.13 Lambda runtime."""

import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime
from email.utils import formataddr
from functools import lru_cache
from urllib.parse import urlsplit
from uuid import UUID, uuid4


LOG = logging.getLogger(__name__)
LEASE_SECONDS = 30
MIN_REMAINING_MS = 5_500
PAYMENT = "ourcar-shop-payment-service"
ORCHESTRATOR = "ourcar-shop-orchestrator"
CANCEL_REASONS = {
    "VEHICLE_UNAVAILABLE": "Veículo indisponível.",
    "PAYMENT_DECLINED": "Pagamento recusado.",
    "PAYMENT_EXPIRED": "Prazo de pagamento vencido.",
    "CUSTOMER_CANCELED": "Desistência registrada.",
}
EMAIL = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_{}\x60|~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
UTC_DATE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|\+00:00)")
PERMANENT_SES_ERRORS = {"MessageRejected", "InvalidParameterValue", "ValidationError"}


class InvalidEnvelope(ValueError):
    pass


class RetryDelivery(Exception):
    pass


@dataclass(frozen=True, repr=False)
class Email:
    message_id: str
    recipient: str
    subject: str
    body: str
    deadline: float | None = None


def require(condition):
    if not condition:
        raise InvalidEnvelope()


def address(value):
    require(isinstance(value, str) and len(value) <= 254 and EMAIL.fullmatch(value) is not None)
    return value


def uuid(value):
    require(isinstance(value, str))
    parsed = UUID(value)
    require(str(parsed) == value.lower())
    return str(parsed)


def utc(value):
    require(isinstance(value, str) and UTC_DATE.fullmatch(value) is not None)
    return datetime.fromisoformat(value).timestamp()


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def decode(body):
    try:
        envelope = json.loads(body, object_pairs_hook=unique_object)
        require(isinstance(envelope, dict))
        require(type(envelope["schemaVersion"]) is int and envelope["schemaVersion"] == 1)
        require(envelope["commandType"] == "SendEmail")
        message_id = uuid(envelope["messageId"])
        uuid(envelope["sagaId"])
        uuid(envelope["correlationId"])
        utc(envelope["timestamp"])
        source = envelope["source"]
        version = envelope.get("sagaVersion")
        if source == ORCHESTRATOR or "sagaVersion" in envelope:
            require(type(version) is int and 0 < version < 2**63)
        payload = envelope["payload"]
        require(isinstance(payload, dict))
        order = uuid(payload["orderId"])
        uuid(payload["buyerId"])
        recipient = address(payload["buyerEmail"])
        data = payload["templateData"]
        require(isinstance(data, dict))
        match payload["template"]:
            case "PAYMENT_CODE":
                require(source == PAYMENT)
                uuid(data["paymentId"])
                code = data["paymentCode"]
                link = data["paymentUrl"]
                require(isinstance(code, str) and code.strip() and len(code) <= 256 and code.isprintable())
                require(isinstance(link, str) and link.isascii() and all(33 <= ord(c) < 127 for c in link))
                url = urlsplit(link)
                require(url.scheme == "https" and bool(url.hostname) and url.username is None and "\\" not in link)
                deadline = utc(data["expiresAt"])
                return Email(message_id, recipient, "OurCar | Código de pagamento",
                             f"Pedido {order}\nCódigo: {code}\nLink: {link}\nVálido até {data['expiresAt']}.", deadline)
            case "READY_FOR_PICKUP":
                require(source == ORCHESTRATOR and not data)
                return Email(message_id, recipient, "OurCar | Veículo pronto para retirada",
                             f"O veículo do pedido {order} está pronto para retirada.")
            case "ORDER_CANCELED":
                require(source == ORCHESTRATOR)
                reason = CANCEL_REASONS[data["reason"]]
                return Email(message_id, recipient, "OurCar | Pedido cancelado",
                             f"O pedido {order} foi cancelado. {reason}")
            case _:
                raise InvalidEnvelope()
    except (KeyError, TypeError, ValueError, RecursionError):
        raise InvalidEnvelope() from None


def error_code(error):
    return getattr(error, "response", {}).get("Error", {}).get("Code")


def is_condition(error):
    return error_code(error) == "ConditionalCheckFailedException"


class Delivery:
    def __init__(self, table, ses, source, retention, now=time.time):
        self.table = table
        self.ses = ses
        self.source = source
        self.retention = retention
        self.now = now

    def acquire(self, message_id):
        now = int(self.now())
        owner = str(uuid4())
        try:
            self.table.put_item(
                Item={"messageId": message_id, "status": "PENDING", "owner": owner,
                      "leaseUntil": now + LEASE_SECONDS, "expiresAt": now + self.retention},
                ConditionExpression="attribute_not_exists(messageId)",
            )
        except Exception as error:
            if not is_condition(error):
                raise
        else:
            return owner

        existing = self.table.get_item(Key={"messageId": message_id}, ConsistentRead=True).get("Item", {})
        if existing.get("status") in {"SENT", "SKIPPED", "FAILED"}:
            return None
        if existing.get("status") != "PENDING" or existing["leaseUntil"] > now:
            raise RetryDelivery()
        try:
            self.table.update_item(
                Key={"messageId": message_id},
                ConditionExpression="#state = :pending AND leaseUntil <= :now",
                UpdateExpression="SET #owner = :owner, leaseUntil = :lease, expiresAt = :expires",
                ExpressionAttributeNames={"#state": "status", "#owner": "owner"},
                ExpressionAttributeValues={":pending": "PENDING", ":now": now, ":owner": owner,
                                           ":lease": now + LEASE_SECONDS, ":expires": now + self.retention},
            )
        except Exception as error:
            if is_condition(error):
                raise RetryDelivery() from None
            raise
        return owner

    def update(self, message_id, owner, state, lease=0):
        self.table.update_item(
            Key={"messageId": message_id},
            ConditionExpression="#state = :pending AND #owner = :owner",
            UpdateExpression="SET #state = :next, leaseUntil = :lease, expiresAt = :expires",
            ExpressionAttributeNames={"#state": "status", "#owner": "owner"},
            ExpressionAttributeValues={":pending": "PENDING", ":owner": owner, ":next": state,
                                       ":lease": lease, ":expires": int(self.now()) + self.retention},
        )

    def deliver(self, email):
        owner = self.acquire(email.message_id)
        if owner is None:
            return
        if email.deadline is not None and self.now() >= email.deadline:
            self.update(email.message_id, owner, "SKIPPED")
            return

        try:
            self.ses.send_email(
                Source=self.source, Destination={"ToAddresses": [email.recipient]},
                Message={"Subject": {"Data": email.subject, "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": email.body, "Charset": "UTF-8"}}},
            )
        except Exception as error:
            code = error_code(error)
            if isinstance(code, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", code):
                LOG.warning("SES SendEmail failed. code=%s", code)
            if code in PERMANENT_SES_ERRORS:
                self.update(email.message_id, owner, "FAILED")
                LOG.warning("Notification rejected permanently by SES.")
                return
            status = getattr(error, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            if code and status < 500:
                # SES returned an explicit client-side rejection. Release the lease for redelivery.
                self.update(email.message_id, owner, "PENDING")
            # A transport timeout or server error can be ambiguous. Leave the lease in place.
            raise RetryDelivery() from None
        self.update(email.message_id, owner, "SENT")


def format_source(sender, name):
    address(sender)
    require(isinstance(name, str) and 0 < len(name) <= 128 and name.isprintable())
    return formataddr((name, sender), charset="utf-8")


@lru_cache(maxsize=1)
def delivery_service():
    import boto3
    from botocore.config import Config

    region = os.environ.get("AWS_REGION_NAME") or os.environ.get("AWS_REGION")
    table_name = os.environ.get("NOTIFICATION_TABLE_NAME", "ourcar-shop-notification-delivery")
    source = format_source(os.environ["SES_SENDER_EMAIL"],
                           os.environ.get("SES_SENDER_NAME", "OurCar Notification"))
    retention = int(os.environ.get("NOTIFICATION_TTL_SECONDS", "2592000"))
    if retention < LEASE_SECONDS:
        raise ValueError("Notification TTL is shorter than its lease.")
    config = Config(connect_timeout=0.3, read_timeout=0.7, retries={"total_max_attempts": 1})
    table = boto3.resource("dynamodb", region_name=region, config=config).Table(table_name)
    ses = boto3.client("ses", region_name=region, config=config)
    return Delivery(table, ses, source, retention)


def handler(event, context):
    failures = []
    service = None
    for record in event["Records"]:
        if context is not None and context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
            failures.append({"itemIdentifier": record["messageId"]})
            continue
        try:
            email = decode(record["body"])
        except InvalidEnvelope:
            LOG.warning("Invalid notification envelope discarded.")
            continue
        try:
            if service is None:
                service = delivery_service()
            service.deliver(email)
        except Exception:
            LOG.warning("Notification delivery deferred for retry.")
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
