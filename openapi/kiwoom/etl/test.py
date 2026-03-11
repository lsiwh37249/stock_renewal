from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'test',
    bootstrap_servers='localhost:9092',
    group_id='my-group',
    enable_auto_commit=False,   # 수동 커밋
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening...")

try:
    while True:  # ← 스트림의 핵심: 끝나지 않는다
        records = consumer.poll(timeout_ms=1000)

        for tp, messages in records.items():
            for message in messages:
                # 1️⃣ process
                print("Received:", message.value)

                # 비즈니스 로직 수행
                # do_something(message.value)

        # 2️⃣ commit
        consumer.commit()

except KeyboardInterrupt:
    print("Stopping consumer...")
finally:
    consumer.close()