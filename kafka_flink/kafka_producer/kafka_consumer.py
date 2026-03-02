import json
from confluent_kafka import Consumer, KafkaError, KafkaException

def main():
    # 1. Configuration
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'sensor-data-local-consumer',
        'auto.offset.reset': 'earliest',
        # Essential for debugging connection issues
        'client.id': 'python-local-consumer',
    }

    consumer = Consumer(conf)

    try:
        # 2. Subscribe to the topic
        consumer.subscribe(['sensor-topic'])
        print("Listening for sensor data... (Ctrl+C to stop)")

        while True:
            # Poll for messages (timeout in seconds)
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition event
                    continue
                else:
                    raise KafkaException(msg.error())

            # 3. Process the data
            try:
                data = json.loads(msg.value().decode('utf-8'))
                
                # Accessing your specific nested structure
                sensor_id = data.get('sensor_id')
                temp = data.get('message', {}).get('temperature')
                ts = data.get('timestamp')

                print(f"[{ts}] Sensor {sensor_id:02}: {temp}°C")
                
            except json.JSONDecodeError:
                print(f"Failed to decode message: {msg.value()}")

    except KeyboardInterrupt:
        print("Aborted by user.")
    finally:
        # 4. Clean up
        consumer.close()

if __name__ == "__main__":
    main()