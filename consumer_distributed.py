import argparse
import json
import time
import pika


def main():
    parser = argparse.ArgumentParser(description="RabbitMQ Distributed Consumer Benchmark")
    parser.add_argument("--queue", type=str, default="benchmark_queue", help="Queue name")
    parser.add_argument("--consumer-id", type=str, default="C1", help="Consumer identifier")
    parser.add_argument("--idle-timeout", type=float, default=10.0, help="Stop after this many seconds without messages")
    args = parser.parse_args()

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", port=5672)
    )
    channel = connection.channel()

    channel.queue_declare(queue=args.queue, durable=True)

    
    channel.basic_qos(prefetch_count=1)

    received_count = 0
    latencies = []
    first_message_time = None
    last_message_time = time.time()
    error_count = 0

    print(f"Consumer {args.consumer_id} started")
    print(f"Waiting for messages from queue '{args.queue}'...")
    print(f"The consumer will stop after {args.idle_timeout} seconds without new messages.")

    def callback(ch, method, properties, body):
        nonlocal received_count, first_message_time, last_message_time, error_count

        now = time.time()

        if first_message_time is None:
            first_message_time = now

        last_message_time = now

        try:
            message = json.loads(body.decode("utf-8"))
            sent_time = message["timestamp"]
            latency = now - sent_time
            latencies.append(latency)
        except Exception as error:
            error_count += 1
            print(f"Consumer {args.consumer_id} error while processing message: {error}")

        received_count += 1
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(
        queue=args.queue,
        on_message_callback=callback,
        auto_ack=False
    )

    while True:
        connection.process_data_events(time_limit=1)

        idle_time = time.time() - last_message_time

        if received_count > 0 and idle_time >= args.idle_timeout:
            break

    end_time = time.time()

    active_time = last_message_time - first_message_time if first_message_time else 0
    elapsed_time = end_time - first_message_time if first_message_time else 0

    throughput = received_count / active_time if active_time > 0 else 0

    avg_latency = sum(latencies) / len(latencies) if latencies else 0
    min_latency = min(latencies) if latencies else 0
    max_latency = max(latencies) if latencies else 0

    print(f"Consumer {args.consumer_id} benchmark finished")
    print(f"Messages received: {received_count}")
    print(f"Active consuming time: {active_time:.4f} seconds")
    print(f"Elapsed time including idle timeout: {elapsed_time:.4f} seconds")
    print(f"Consumer throughput: {throughput:.2f} messages/second")
    print(f"Average latency: {avg_latency * 1000:.2f} ms")
    print(f"Minimum latency: {min_latency * 1000:.2f} ms")
    print(f"Maximum latency: {max_latency * 1000:.2f} ms")
    print(f"Errors: {error_count}")

    connection.close()


if __name__ == "__main__":
    main()