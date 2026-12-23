import json
import logging
import threading
import time
from typing import Callable, Dict, Any, Optional
from concurrent.futures import ThreadPoolExecutor, TimeoutError
import pika
from pika.exchange_type import ExchangeType

from app.config import config as app_config

logger = logging.getLogger(__name__)


class RabbitMQClient:
    """RabbitMQ client with auto-reconnect support."""

    def __init__(self):
        self._connection = None
        self._channel = None
        self._connection_lock = threading.Lock()
        self._should_reconnect = True
        self._reconnect_attempts = 0
        self._max_reconnect_attempts = 10
        self._reconnect_delay = 5

        # Thread pool for parallel message processing
        self._executor = None
        self._max_workers = app_config.rabbitmq_consumer_threads
        self._prefetch_count = app_config.rabbitmq_prefetch_count

        # Store consumer connections separately
        self._main_consumer_connection = None
        self._notification_consumer_connection = None
        self._consumer_callback = None

    def connect(self) -> bool:
        """Establish connection to RabbitMQ for publishing."""
        try:
            if self._connection and self._connection.is_open:
                logger.info("Already connected to RabbitMQ")
                return True

            credentials = pika.PlainCredentials(
                app_config.rabbitmq_user, app_config.rabbitmq_password
            )
            parameters = pika.ConnectionParameters(
                host=app_config.rabbitmq_host,
                port=app_config.rabbitmq_port,
                credentials=credentials,
                heartbeat=60,  # ✅ Shorter heartbeat for better detection
                blocked_connection_timeout=300,
                connection_attempts=3,
                retry_delay=5,
            )

            self._connection = pika.BlockingConnection(parameters)
            self._channel = self._connection.channel()

            # Set up connection close callback
            self._connection.add_callback_threadsafe(self._on_connection_closed)

            # Declare exchanges and queues
            self._setup_infrastructure()

            # Initialize thread pool
            self._executor = ThreadPoolExecutor(
                max_workers=self._max_workers, thread_name_prefix="RabbitMQWorker"
            )

            # Set prefetch count
            self._channel.basic_qos(prefetch_count=app_config.rabbitmq_prefetch_count)

            logger.info(f"✅ Connected to RabbitMQ successfully")
            logger.info(f"   Main Queue: {app_config.rabbitmq_queue}")
            logger.info(
                f"   Notification Queue: {app_config.rabbitmq_notification_queue}"
            )
            logger.info(f"   Workers: {self._max_workers}")
            logger.info(f"   Prefetch: {self._prefetch_count}")
            self._reconnect_attempts = 0
            return True

        except Exception as e:
            logger.error(f"Failed to connect to RabbitMQ: {e}")
            return False

    def _on_connection_closed(self):
        """Called when connection is closed unexpectedly."""
        logger.warning(
            "⚠️ RabbitMQ connection closed unexpectedly, will attempt to reconnect"
        )
        self._reconnect()

    def _reconnect(self):
        """Attempt to reconnect with exponential backoff."""
        if not self._should_reconnect:
            return

        self._reconnect_attempts += 1
        delay = min(self._reconnect_delay * (2**self._reconnect_attempts), 60)

        logger.info(
            f"🔄 Reconnect attempt {self._reconnect_attempts}/{self._max_reconnect_attempts} in {delay}s"
        )

        if self._reconnect_attempts > self._max_reconnect_attempts:
            logger.error("❌ Max reconnect attempts reached, giving up")
            return

        time.sleep(delay)

        # Close any existing connections
        try:
            if self._connection and self._connection.is_open:
                self._connection.close()
        except:
            pass

        # Try to reconnect
        if self.connect():
            logger.info("✅ Reconnected successfully!")
            self._reconnect_attempts = 0
            # Restart consumer if needed
            if self._consumer_callback:
                self._restart_consumer()
        else:
            self._reconnect()

    def _restart_consumer(self):
        """Restart the consumer after reconnection."""
        if self._consumer_callback:
            logger.info("🔄 Restarting consumer after reconnection...")
            # Start consumer in a new thread
            thread = threading.Thread(
                target=self._start_consuming_with_reconnect,
                args=(self._consumer_callback,),
                daemon=True,
            )
            thread.start()

    def _setup_infrastructure(self):
        """Setup exchanges, queues, and bindings."""
        if not self._channel:
            return

        # Main queue setup
        self._channel.exchange_declare(
            exchange=app_config.rabbitmq_exchange,
            exchange_type=ExchangeType.direct,
            durable=True,
        )
        self._channel.queue_declare(queue=app_config.rabbitmq_queue, durable=True)
        self._channel.queue_bind(
            exchange=app_config.rabbitmq_exchange,
            queue=app_config.rabbitmq_queue,
            routing_key=app_config.rabbitmq_routing_key,
        )

        # Notification queue setup
        self._channel.exchange_declare(
            exchange=app_config.rabbitmq_notification_exchange,
            exchange_type=ExchangeType.direct,
            durable=True,
        )
        self._channel.queue_declare(
            queue=app_config.rabbitmq_notification_queue, durable=True
        )
        self._channel.queue_bind(
            exchange=app_config.rabbitmq_notification_exchange,
            queue=app_config.rabbitmq_notification_queue,
            routing_key=app_config.rabbitmq_notification_routing_key,
        )

    def is_connected(self) -> bool:
        """Check if the client is connected to RabbitMQ for publishing."""
        if self._connection and self._connection.is_open:
            return True
        if self._main_consumer_connection and self._main_consumer_connection.is_open:
            return True
        if (
            self._notification_consumer_connection
            and self._notification_consumer_connection.is_open
        ):
            return True
        return False

    def ensure_publisher_connection(self) -> bool:
        """Ensure the publisher connection is open."""
        if not self.is_connected() or not self._channel or self._channel.is_closed:
            return self.connect()
        return True

    def publish_message(self, message: Dict[str, Any]) -> bool:
        """Publish a message to the main queue."""
        try:
            with self._connection_lock:
                if not self.ensure_publisher_connection():
                    logger.error("Failed to ensure publisher connection")
                    return False

                self._channel.basic_publish(
                    exchange=app_config.rabbitmq_exchange,
                    routing_key=app_config.rabbitmq_routing_key,
                    body=json.dumps(message),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                    ),
                )
                logger.debug(
                    f"Published message to main queue: {message.get('action', 'unknown')}"
                )
                return True

        except Exception as e:
            logger.error(f"Failed to publish message: {e}")
            return False

    def publish_notification(self, message: Dict[str, Any]) -> bool:
        for attempt in (1, 2):
            try:
                with self._connection_lock:
                    if not self.ensure_publisher_connection():
                        logger.error("Failed to ensure publisher connection")
                        return False

                    self._channel.basic_publish(
                        exchange=app_config.rabbitmq_notification_exchange,
                        routing_key=app_config.rabbitmq_notification_routing_key,
                        body=json.dumps(message),
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                            content_type="application/json",
                        ),
                    )
                    logger.debug(
                        f"Published notification: {message.get('action', 'unknown')}"
                    )
                    return True

            except Exception as e:
                logger.error(f"Failed to publish notification (attempt {attempt}): {e}")
                # Force a real reconnect — don't trust is_open, the socket may be
                # dead server-side even though pika still thinks it's open.
                with self._connection_lock:
                    try:
                        if self._connection and self._connection.is_open:
                            self._connection.close()
                    except Exception:
                        pass
                    self._connection = None
                    self._channel = None

                if attempt == 2:
                    return False
                # else: loop continues to attempt 2 with a forced fresh connection

        return False

    def start_consuming_main(self, callback: Callable[[Dict[str, Any]], None]):
        """Start consuming messages from the main queue with auto-reconnect."""
        self._consumer_callback = callback
        self._start_consuming_with_reconnect(callback)

    def _start_consuming_with_reconnect(
        self, callback: Callable[[Dict[str, Any]], None]
    ):
        """Start consuming with auto-reconnect capability."""
        while self._should_reconnect:
            try:
                self._start_consuming_main_loop(callback)
            except Exception as e:
                logger.error(f"Consumer error: {e}")
                if self._should_reconnect:
                    logger.info("🔄 Consumer will restart in 5 seconds...")
                    time.sleep(5)
                    continue
                break

    def _start_consuming_main_loop(self, callback: Callable[[Dict[str, Any]], None]):
        """The main consumer loop."""
        connection = None
        channel = None

        try:
            # Create a dedicated connection for this consumer
            credentials = pika.PlainCredentials(
                app_config.rabbitmq_user, app_config.rabbitmq_password
            )
            parameters = pika.ConnectionParameters(
                host=app_config.rabbitmq_host,
                port=app_config.rabbitmq_port,
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=300,
                connection_attempts=3,
                retry_delay=5,
            )

            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()

            self._main_consumer_connection = connection

            # Setup infrastructure
            channel.exchange_declare(
                exchange=app_config.rabbitmq_exchange,
                exchange_type=ExchangeType.direct,
                durable=True,
            )
            channel.queue_declare(queue=app_config.rabbitmq_queue, durable=True)
            channel.queue_bind(
                exchange=app_config.rabbitmq_exchange,
                queue=app_config.rabbitmq_queue,
                routing_key=app_config.rabbitmq_routing_key,
            )

            channel.exchange_declare(
                exchange=app_config.rabbitmq_notification_exchange,
                exchange_type=ExchangeType.direct,
                durable=True,
            )
            channel.queue_declare(
                queue=app_config.rabbitmq_notification_queue, durable=True
            )
            channel.queue_bind(
                exchange=app_config.rabbitmq_notification_exchange,
                queue=app_config.rabbitmq_notification_queue,
                routing_key=app_config.rabbitmq_notification_routing_key,
            )

            channel.basic_qos(prefetch_count=app_config.rabbitmq_prefetch_count)

            def on_message(ch, method, properties, body):
                try:
                    message = json.loads(body.decode("utf-8"))
                    logger.info(
                        f"📨 [Main] Processing: {message.get('action', 'unknown')} (delivery_tag: {method.delivery_tag})"
                    )
                    callback(message)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    logger.debug(f"✅ [Main] Acknowledged: {method.delivery_tag}")

                except Exception as e:
                    logger.error(f"❌ [Main] Error processing message: {e}")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            channel.basic_consume(
                queue=app_config.rabbitmq_queue, on_message_callback=on_message
            )

            logger.info("✅ Started Main consumer")
            channel.start_consuming()

        except Exception as e:
            logger.error(f"Error in Main consumer: {e}")
            if connection and connection.is_open:
                connection.close()
            self._main_consumer_connection = None
            raise  # Re-raise to trigger reconnect

    def start_consuming_notifications(self, callback: Callable[[Dict[str, Any]], None]):
        """Start consuming messages from the notification queue."""
        return self._start_consuming_with_reconnect_for_notification(callback)

    def _start_consuming_with_reconnect_for_notification(
        self, callback: Callable[[Dict[str, Any]], None]
    ):
        """Start consuming notification with auto-reconnect."""
        while self._should_reconnect:
            try:
                self._start_consuming_notification_loop(callback)
            except Exception as e:
                logger.error(f"Notification consumer error: {e}")
                if self._should_reconnect:
                    logger.info("🔄 Notification consumer will restart in 5 seconds...")
                    time.sleep(5)
                    continue
                break

    def _start_consuming_notification_loop(
        self, callback: Callable[[Dict[str, Any]], None]
    ):
        """The notification consumer loop."""
        connection = None
        channel = None

        try:
            credentials = pika.PlainCredentials(
                app_config.rabbitmq_user, app_config.rabbitmq_password
            )
            parameters = pika.ConnectionParameters(
                host=app_config.rabbitmq_host,
                port=app_config.rabbitmq_port,
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=300,
                connection_attempts=3,
                retry_delay=5,
            )

            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()

            self._notification_consumer_connection = connection

            # Setup infrastructure
            channel.exchange_declare(
                exchange=app_config.rabbitmq_exchange,
                exchange_type=ExchangeType.direct,
                durable=True,
            )
            channel.queue_declare(queue=app_config.rabbitmq_queue, durable=True)
            channel.queue_bind(
                exchange=app_config.rabbitmq_exchange,
                queue=app_config.rabbitmq_queue,
                routing_key=app_config.rabbitmq_routing_key,
            )

            channel.exchange_declare(
                exchange=app_config.rabbitmq_notification_exchange,
                exchange_type=ExchangeType.direct,
                durable=True,
            )
            channel.queue_declare(
                queue=app_config.rabbitmq_notification_queue, durable=True
            )
            channel.queue_bind(
                exchange=app_config.rabbitmq_notification_exchange,
                queue=app_config.rabbitmq_notification_queue,
                routing_key=app_config.rabbitmq_notification_routing_key,
            )

            channel.basic_qos(prefetch_count=app_config.rabbitmq_prefetch_count)

            def on_message(ch, method, properties, body):
                try:
                    message = json.loads(body.decode("utf-8"))
                    logger.info(
                        f"📨 [Notification] Processing: {message.get('action', 'unknown')} (delivery_tag: {method.delivery_tag})"
                    )
                    callback(message)
                    ch.basic_ack(delivery_tag=method.delivery_tag)

                except Exception as e:
                    logger.error(f"❌ [Notification] Error processing message: {e}")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            channel.basic_consume(
                queue=app_config.rabbitmq_notification_queue,
                on_message_callback=on_message,
            )

            logger.info("✅ Started Notification consumer")
            channel.start_consuming()

        except Exception as e:
            logger.error(f"Error in Notification consumer: {e}")
            if connection and connection.is_open:
                connection.close()
            self._notification_consumer_connection = None
            raise

    def close(self):
        """Close all RabbitMQ connections and thread pool."""
        self._should_reconnect = False

        try:
            # Close consumer connections
            if (
                self._main_consumer_connection
                and self._main_consumer_connection.is_open
            ):
                try:
                    self._main_consumer_connection.close()
                except:
                    pass
                self._main_consumer_connection = None

            if (
                self._notification_consumer_connection
                and self._notification_consumer_connection.is_open
            ):
                try:
                    self._notification_consumer_connection.close()
                except:
                    pass
                self._notification_consumer_connection = None

            # Shutdown thread pool
            if self._executor:
                logger.info("Shutting down thread pool...")
                self._executor.shutdown(wait=True, cancel_futures=False)
                logger.info("Thread pool shutdown complete")

            # Close main connection
            if self._channel and self._channel.is_open:
                self._channel.close()
            if self._connection and self._connection.is_open:
                self._connection.close()

            logger.info("Closed all RabbitMQ connections")

        except Exception as e:
            logger.error(f"Error closing RabbitMQ connections: {e}")


# Singleton instance
rabbitmq_client = RabbitMQClient()
