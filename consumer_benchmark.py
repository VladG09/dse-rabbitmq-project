import argparse
import json
import time
import pika


def main():
    parser = argparse.ArgumentParser(description="RabbitMQ Consumer Benchmark")
    parser.add_argument("--messages", type=int, default=1000, help="Number of messages to consume")
    parser.add_argument("--queue", type=str, default="benchmark_queue", help="Queue name")
    args = parser.parse_args()

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", port=5672)
    )
    channel = connection.channel()

    channel.queue_declare(queue=args.queue, durable=True)
    channel.basic_qos(prefetch_count=100)

    received_count = 0
    latencies = []
    start_time = None

    print("Consumer started")
    print(f"Waiting to consume {args.messages} messages from queue '{args.queue}'...")

    def callback(ch, method, properties, body):
        nonlocal received_count, start_time

        if start_time is None:
            start_time = time.time()

        receive_time = time.time()

        try:
            message = json.loads(body.decode("utf-8"))
            sent_time = message["timestamp"]
            latency = receive_time - sent_time
            latencies.append(latency)
        except Exception as error:
            print(f"Error while processing message: {error}")

        received_count += 1
        ch.basic_ack(delivery_tag=method.delivery_tag)

        if received_count >= args.messages:
            ch.stop_consuming()

    channel.basic_consume(
        queue=args.queue,
        on_message_callback=callback,
        auto_ack=False
    )

    channel.start_consuming()

    end_time = time.time()
    total_time = end_time - start_time if start_time else 0
    throughput = received_count / total_time if total_time > 0 else 0

    avg_latency = sum(latencies) / len(latencies) if latencies else 0
    min_latency = min(latencies) if latencies else 0
    max_latency = max(latencies) if latencies else 0

    print("Consumer benchmark finished")
    print(f"Messages received: {received_count}")
    print(f"Total consuming time: {total_time:.4f} seconds")
    print(f"Consumer throughput: {throughput:.2f} messages/second")
    print(f"Average latency: {avg_latency * 1000:.2f} ms")
    print(f"Minimum latency: {min_latency * 1000:.2f} ms")
    print(f"Maximum latency: {max_latency * 1000:.2f} ms")

    connection.close()


if __name__ == "__main__":
    main()


