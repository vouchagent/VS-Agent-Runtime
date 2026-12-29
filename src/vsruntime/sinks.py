"""Where the runtime publishes an event when an invocation ends: ``runtime.sink(sink)``.

Each sink has an ``ident`` (what makes it the same sink on every worker) and ``send(event)``, which
raises when the event could not be handed over, so the runtime tries again later. The event is a
CloudEvents 1.0 document (a dict); its ``id`` is the same on every attempt, so what receives it can
drop a repeat. Clients are yours: pass the ones you have already made (``boto3``, ``confluent_kafka``,
``google.cloud.pubsub_v1``, ``azure.eventhub``), or leave them out where the sink can make its own.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import urllib.request
from typing import Any, Callable


def _body(event: dict) -> str:
    return json.dumps(event, separators=(",", ":"), default=str)


class WebhookSink:
    """POST the event as JSON. With ``secret``, ``X-VSRT-Signature: sha256=<hex of HMAC-SHA256 of the body>``
    lets the receiver check who sent it; ``X-VSRT-Event-Id`` carries the id to drop repeats by."""

    def __init__(self, url: str, *, secret: str | None = None, headers: dict | None = None, timeout: float = 10.0):
        if not url.startswith(("http://", "https://")):
            raise ValueError("a webhook address starts with http:// or https://")
        self.url, self.secret, self.headers, self.timeout = url, secret, dict(headers or {}), timeout
        self.ident = "webhook:" + hashlib.sha256(url.encode()).hexdigest()[:12]

    def send(self, event: dict) -> None:
        data = _body(event).encode()
        headers = {"Content-Type": "application/cloudevents+json", "User-Agent": "vs-agent-runtime",
                   "X-VSRT-Event-Id": event["id"], **self.headers}
        if self.secret:
            headers["X-VSRT-Signature"] = "sha256=" + hmac.new(self.secret.encode(), data, hashlib.sha256).hexdigest()
        with urllib.request.urlopen(urllib.request.Request(self.url, data=data, method="POST", headers=headers),
                                    timeout=self.timeout) as r:
            r.read()


class SqsSink:
    """Send to an SQS queue. A FIFO queue (its name ends in ``.fifo``) gets the event id as the
    deduplication id and the invocation as the message group, so repeats are dropped and one invocation's
    events stay in order."""

    def __init__(self, queue_url: str, *, client: Any = None):
        if client is None:
            import boto3
            client = boto3.client("sqs")
        self.client, self.queue_url = client, queue_url
        self.ident = "sqs:" + queue_url

    def send(self, event: dict) -> None:
        args = {"QueueUrl": self.queue_url, "MessageBody": _body(event),
                "MessageAttributes": {"type": {"DataType": "String", "StringValue": event["type"]}}}
        if self.queue_url.endswith(".fifo"):
            args.update(MessageGroupId=event["subject"], MessageDeduplicationId=event["id"])
        self.client.send_message(**args)


class SnsSink:
    def __init__(self, topic_arn: str, *, client: Any = None):
        if client is None:
            import boto3
            client = boto3.client("sns")
        self.client, self.topic_arn = client, topic_arn
        self.ident = "sns:" + topic_arn

    def send(self, event: dict) -> None:
        args = {"TopicArn": self.topic_arn, "Message": _body(event),
                "MessageAttributes": {"type": {"DataType": "String", "StringValue": event["type"]}}}
        if self.topic_arn.endswith(".fifo"):
            args.update(MessageGroupId=event["subject"], MessageDeduplicationId=event["id"])
        self.client.publish(**args)


class EventBridgeSink:
    """Put the event on an EventBridge bus: ``source`` is ``vsrt.<namespace>``, ``detail-type`` the event type."""

    def __init__(self, bus: str = "default", *, client: Any = None, source_prefix: str = "vsrt"):
        if client is None:
            import boto3
            client = boto3.client("events")
        self.client, self.bus, self.prefix = client, bus, source_prefix
        self.ident = "eventbridge:" + bus

    def send(self, event: dict) -> None:
        got = self.client.put_events(Entries=[{
            "EventBusName": self.bus, "Source": f"{self.prefix}.{event['data']['namespace']}",
            "DetailType": event["type"], "Detail": _body(event), "Resources": [event["subject"]]}])
        if got.get("FailedEntryCount"):
            raise RuntimeError(f"EventBridge refused the event: {got['Entries'][0].get('ErrorMessage')}")


class KafkaSink:
    """Produce to a Kafka topic with a ``confluent_kafka.Producer``; the key is the invocation id, so one
    invocation's events stay in order on a partition."""

    def __init__(self, producer: Any, topic: str, *, flush_seconds: float = 10.0):
        self.producer, self.topic, self.flush = producer, topic, flush_seconds
        self.ident = "kafka:" + topic

    def send(self, event: dict) -> None:
        failed: list = []
        self.producer.produce(self.topic, value=_body(event).encode(), key=event["subject"].encode(),
                              headers=[("ce_id", event["id"].encode()), ("ce_type", event["type"].encode())],
                              on_delivery=lambda err, msg: failed.append(err) if err else None)
        if self.producer.flush(self.flush):
            raise RuntimeError("Kafka did not confirm the event in time")
        if failed:
            raise RuntimeError(f"Kafka refused the event: {failed[0]}")


class PubSubSink:
    """Publish to Google Pub/Sub with a ``google.cloud.pubsub_v1.PublisherClient`` and a topic path
    (``projects/p/topics/t``). The event type and id go in as attributes."""

    def __init__(self, publisher: Any, topic_path: str, *, timeout: float = 15.0):
        self.publisher, self.topic, self.timeout = publisher, topic_path, timeout
        self.ident = "pubsub:" + topic_path

    def send(self, event: dict) -> None:
        self.publisher.publish(self.topic, _body(event).encode(), type=event["type"], event_id=event["id"],
                               subject=event["subject"]).result(timeout=self.timeout)


class EventHubsSink:
    """Send to Azure Event Hubs with an ``azure.eventhub.EventHubProducerClient``. The invocation id is the
    partition key, so one invocation's events stay in order."""

    def __init__(self, producer: Any, *, name: str = "eventhub"):
        self.producer = producer
        self.ident = "eventhubs:" + name

    def send(self, event: dict) -> None:
        from azure.eventhub import EventData
        batch = self.producer.create_batch(partition_key=event["subject"])
        data = EventData(_body(event))
        data.properties = {"type": event["type"], "event_id": event["id"]}
        batch.add(data)
        self.producer.send_batch(batch)


class CallableSink:
    """Wrap a function ``send(event)`` of your own."""

    def __init__(self, fn: Callable[[dict], None], ident: str):
        self.send, self.ident = fn, ident
