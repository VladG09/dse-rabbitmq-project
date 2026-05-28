import argparse
import json
import time
import pika


def create_payload(size_bytes: int) -> str:
    return "x" * size_bytes


def main():
    parser = argparse.ArgumentParser(description="RabbitMQ Producer Benchmark")
    parser.add_argument("--messages", type=int, default=1000, help="Number of messages to send")
    parser.add_argument("--size", type=int, default=100, help="Payload size in bytes")
    parser.add_argument("--queue", type=str, default="benchmark_queue", help="Queue name")
    args = parser.parse_args()

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", port=5672)
    )
    channel = connection.channel()

    channel.queue_declare(queue=args.queue, durable=True)

    payload_text = create_payload(args.size)

    start_time = time.time()

    for i in range(args.messages):
        message = {
            "id": i,
            "timestamp": time.time(),
            "payload": payload_text
        }

        channel.basic_publish(
            exchange="",
            routing_key=args.queue,
            body=json.dumps(message),
            properties=pika.BasicProperties(delivery_mode=2)
        )

    end_time = time.time()
    total_time = end_time - start_time
    throughput = args.messages / total_time if total_time > 0 else 0

    print("Producer benchmark finished")
    print(f"Messages sent: {args.messages}")
    print(f"Payload size: {args.size} bytes")
    print(f"Total sending time: {total_time:.4f} seconds")
    print(f"Producer throughput: {throughput:.2f} messages/second")

    connection.close()


if __name__ == "__main__":
    main()