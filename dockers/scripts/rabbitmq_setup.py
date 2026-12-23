# scripts/rabbitmq_setup.py

import pika
import os
import time
import sys


def setup_rabbitmq():
    """Setup RabbitMQ queues, exchanges, and bindings."""

    # Get configuration from environment
    host = os.getenv("RABBITMQ_HOST", "127.0.0.1")
    port = int(os.getenv("RABBITMQ_PORT", 5672))
    user = os.getenv("RABBITMQ_USER", "rabbit")
    password = os.getenv("RABBITMQ_PASSWORD", "rabbit@123")

    # Main queue
    exchange = os.getenv("RABBITMQ_EXCHANGE", "com.prod.brilliantrocket.exchange")
    queue = os.getenv("RABBITMQ_QUEUE", "com.prod.brilliantrocket.queue")
    routing_key = os.getenv("RABBITMQ_ROUTING_KEY", "com.prod.brilliantrocket.routing")

    # ✅ Notification queue
    notification_exchange = os.getenv(
        "RABBITMQ_NOTIFICATION_EXCHANGE",
        "com.prod.brilliantrocket.notification.exchange",
    )
    notification_queue = os.getenv(
        "RABBITMQ_NOTIFICATION_QUEUE", "com.prod.brilliantrocket.notification.queue"
    )
    notification_routing_key = os.getenv(
        "RABBITMQ_NOTIFICATION_ROUTING_KEY",
        "com.prod.brilliantrocket.notification.routing",
    )

    print(f"🔧 Setting up RabbitMQ infrastructure...")
    print(f"   Main Queue: {queue}")
    print(f"   Notification Queue: {notification_queue}")

    # Retry connection
    max_retries = 10
    retry_delay = 5

    for attempt in range(max_retries):
        try:
            credentials = pika.PlainCredentials(user, password)
            parameters = pika.ConnectionParameters(
                host=host, port=port, credentials=credentials, connection_attempts=1
            )

            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()

            # ============================================
            # 1. MAIN QUEUE SETUP
            # ============================================
            print("📤 Creating main exchange...")
            channel.exchange_declare(
                exchange=exchange,
                exchange_type="direct",
                durable=True,
                auto_delete=False,
            )

            print("📥 Creating main queue...")
            channel.queue_declare(
                queue=queue, durable=True, auto_delete=False, exclusive=False
            )

            print("🔗 Binding main queue...")
            channel.queue_bind(exchange=exchange, queue=queue, routing_key=routing_key)
            print(f"✅ Main queue '{queue}' created")

            # ============================================
            # 2. NOTIFICATION QUEUE SETUP (NEW)
            # ============================================
            print("📤 Creating notification exchange...")
            channel.exchange_declare(
                exchange=notification_exchange,
                exchange_type="direct",
                durable=True,
                auto_delete=False,
            )

            print("📥 Creating notification queue...")
            channel.queue_declare(
                queue=notification_queue,
                durable=True,
                auto_delete=False,
                exclusive=False,
            )

            print("🔗 Binding notification queue...")
            channel.queue_bind(
                exchange=notification_exchange,
                queue=notification_queue,
                routing_key=notification_routing_key,
            )
            print(f"✅ Notification queue '{notification_queue}' created")

            # ============================================
            # 3. DEAD LETTER QUEUE SETUP (Optional)
            # ============================================
            # Dead Letter for Main Queue
            dlx_exchange = f"{exchange}.dlx"
            dlx_queue = f"{queue}.dlx"
            dlx_routing_key = f"{routing_key}.dlx"

            print("📤 Creating Dead Letter Exchange...")
            channel.exchange_declare(
                exchange=dlx_exchange,
                exchange_type="direct",
                durable=True,
                auto_delete=False,
            )

            print("📥 Creating Dead Letter Queue...")
            channel.queue_declare(queue=dlx_queue, durable=True, auto_delete=False)

            print("🔗 Binding Dead Letter Queue...")
            channel.queue_bind(
                exchange=dlx_exchange, queue=dlx_queue, routing_key=dlx_routing_key
            )

            # ============================================
            # 4. NOTIFICATION DEAD LETTER QUEUE
            # ============================================
            notification_dlx_exchange = f"{notification_exchange}.dlx"
            notification_dlx_queue = f"{notification_queue}.dlx"
            notification_dlx_routing_key = f"{notification_routing_key}.dlx"

            print("📤 Creating Notification Dead Letter Exchange...")
            channel.exchange_declare(
                exchange=notification_dlx_exchange,
                exchange_type="direct",
                durable=True,
                auto_delete=False,
            )

            print("📥 Creating Notification Dead Letter Queue...")
            channel.queue_declare(
                queue=notification_dlx_queue, durable=True, auto_delete=False
            )

            print("🔗 Binding Notification Dead Letter Queue...")
            channel.queue_bind(
                exchange=notification_dlx_exchange,
                queue=notification_dlx_queue,
                routing_key=notification_dlx_routing_key,
            )

            connection.close()
            print("✅ RabbitMQ setup completed successfully!")
            print(f"   ✅ Main Queue: {queue}")
            print(f"   ✅ Notification Queue: {notification_queue}")
            return True

        except Exception as e:
            print(f"⚠️ Attempt {attempt + 1}/{max_retries} failed: {e}")
            if attempt < max_retries - 1:
                print(f"⏳ Waiting {retry_delay} seconds before retry...")
                time.sleep(retry_delay)
            else:
                print("❌ All retries failed!")
                return False


if __name__ == "__main__":
    success = setup_rabbitmq()
    sys.exit(0 if success else 1)
