"""SNS fan-out of window notifications: one topic, two SQS subscriber queues, one dead-letter queue (LocalStack)."""
import json, time
import boto3

ENDPOINT = "http://localhost:54566"
QUEUES = ("billing", "analytics")


def client(svc):
    return boto3.client(svc, endpoint_url=ENDPOINT, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


def setup(prefix, max_receive=2):
    """Create topic, DLQ, and two queues (each redrives to the DLQ after max_receive failed receives); subscribe both."""
    sns, sqs = client("sns"), client("sqs")
    topic = sns.create_topic(Name=f"{prefix}-windows")["TopicArn"]
    dlq = sqs.create_queue(QueueName=f"{prefix}-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    urls = {}
    for q in QUEUES:
        url = sqs.create_queue(QueueName=f"{prefix}-{q}", Attributes={
            "VisibilityTimeout": "1",
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": str(max_receive)})})["QueueUrl"]
        arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": "sqs:SendMessage", "Resource": arn,
            "Condition": {"ArnEquals": {"aws:SourceArn": topic}}}]})})
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
        urls[q] = url
    return topic, urls, dlq


def late_events(events, watermark_ms=120_000):
    """Events whose event time is behind (max event time seen so far - watermark): the Spark job drops these, so
    they are the late-data corrections worth announcing. Input is in arrival order."""
    hi, late = 0, []
    for e in events:
        if e["event_ms"] < hi - watermark_ms:
            late.append(e)
        hi = max(hi, e["event_ms"])
    return late


def publish_windows(topic, windows, kind="window_finalized"):
    sns = client("sns")
    for w in windows:
        sns.publish(TopicArn=topic, Message=json.dumps({"kind": kind, **w}), MessageAttributes={"kind": {"DataType": "String", "StringValue": kind}})
    return len(windows)


def consume(url, handler, wait_s=8):
    """Receive until the queue is quiet for wait_s. handler raising = message not deleted (returns to queue, then DLQ)."""
    sqs, ok, failed, end = client("sqs"), 0, 0, time.time() + wait_s
    while time.time() < end:
        for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", []):
            try:
                handler(json.loads(m["Body"])); sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"]); ok += 1
            except Exception:
                failed += 1
            end = time.time() + wait_s
    return ok, failed


def count(url):
    a = client("sqs").get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"])
