import json
from typing import Any

import boto3

REGION = "us-east-1"
NAME = "weir-alerts"
# moto accepts any credentials; these placeholders are only ever sent to the configured endpoint.
_PLACEHOLDER = "testing"


def client(service: str, endpoint: str) -> Any:
    """A boto3 client for the endpoint, never reading the default AWS credential chain."""
    return boto3.client(
        service,  # type: ignore[call-overload]
        endpoint_url=endpoint,
        region_name=REGION,
        aws_access_key_id=_PLACEHOLDER,
        aws_secret_access_key=_PLACEHOLDER,
    )


def ensure(endpoint: str) -> tuple[str, str]:
    """Create the alert topic, queue and raw-delivery subscription if absent.

    Returns the topic ARN and the queue URL. Safe to call repeatedly.
    """
    sns = client("sns", endpoint)
    sqs = client("sqs", endpoint)
    topic_arn: str = sns.create_topic(Name=NAME)["TopicArn"]
    queue_url: str = sqs.create_queue(QueueName=NAME)["QueueUrl"]
    queue_arn: str = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "sns.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": queue_arn,
                "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}},
            }
        ],
    }
    sqs.set_queue_attributes(QueueUrl=queue_url, Attributes={"Policy": json.dumps(policy)})
    subscription_arn: str = sns.subscribe(
        TopicArn=topic_arn, Protocol="sqs", Endpoint=queue_arn, ReturnSubscriptionArn=True
    )["SubscriptionArn"]
    sns.set_subscription_attributes(
        SubscriptionArn=subscription_arn, AttributeName="RawMessageDelivery", AttributeValue="true"
    )
    return topic_arn, queue_url
