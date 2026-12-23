"""
RabbitMQ Event Publisher Module.

This module defines a utility function to send JSON-encoded events to a
RabbitMQ queue. It is used to communicate events between services in the
CICD Orchestrator system. The connection parameters are loaded from the
application configuration.

Functions:
    send_event(payload: dict): Publishes a single event to the
    "queue.odoo.website-launch" queue.
"""
import json
import pika
from app.config import config

def send_event(payload: dict):
    """
    Send a JSON-formatted payload to a RabbitMQ queue.

    This function establishes a connection to RabbitMQ using the URL defined in the application's 
    configuration, declares a durable queue named "queue.odoo.website-launch", and publishes the 
    given payload as a message to that queue. The message content type is set to 'application/json'.

    Args:
        payload (dict): The data to send to the RabbitMQ queue, which will be serialized as JSON.

    Raises:
        pika.exceptions.AMQPConnectionError: If the connection to RabbitMQ cannot be established.
        pika.exceptions.ChannelError: If there is an issue with channel setup or publishing.

    Example:
        send_event({
            "CLIENT_NAME": "client123",
            "RANDOM_ID": "abc123",
            "ODOO_VERSION": "15",
            "MASTER_DB": "odoo_master",
            "POSTGRES_PASSWORD": "odoo123"
        })
    """
    conn = pika.BlockingConnection(pika.URLParameters(config.rabbitmq_url))
    ch = conn.channel()
    ch.queue_declare(queue="queue.odoo.website-launch", durable=True)
    ch.basic_publish(
        exchange='',
        routing_key="queue.odoo.website-launch",
        body=json.dumps(payload),
        properties=pika.BasicProperties(content_type='application/json')
    )
    conn.close()
