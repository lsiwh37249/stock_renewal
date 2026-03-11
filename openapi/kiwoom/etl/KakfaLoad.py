"""
Kafka 전송 (kafka-python 사용).
설치: pip install kafka-python  (주의: 'kafka' 패키지가 아닌 'kafka-python')
Python 3.7+ 에서는 구버전 kafka 패키지의 self.async 문법 오류가 있으므로
  pip uninstall kafka
  pip install kafka-python
으로 kafka-python 2.0+ 를 설치하세요.
"""

import json
from kafka import KafkaProducer, KafkaConsumer


class KakfaLoad:
    def __init__(self, topic, bootstrap_servers='localhost:9092'):
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
        )
        self.kafka_consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='latest',  # 토픽 처음부터 읽기 (test.py와 동일)
            enable_auto_commit=False,    # 수동 커밋 (중요)
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.topic = topic

    def load(self, data):
        """dict 또는 str을 토픽에 전송."""
        if isinstance(data, dict):
            self.kafka_producer.send(self.topic, value=data)
        else:
            self.kafka_producer.send(
                self.topic,
                value=data if isinstance(data, bytes) else data.encode('utf-8'),
            )
        self.kafka_producer.flush()

    def get_data(self):
        try:
            records = self.kafka_consumer.poll(timeout_ms=1000)
            print("메시지 수신 성공:", records)
            return records
        except Exception as e:
            print("메시지 수신 실패:", e)
            return None
    

    def stream(self, handler):
        """
        handler: 메시지를 처리하는 함수
        """
        try:
            for message in self.kafka_consumer:
                try:
                    handler(message.value)
                    self.kafka_consumer.commit()  # 처리 성공 시 커밋
                except Exception as e:
                    print("메시지 처리 실패:", e)
                    # 커밋 안 하면 재처리됨
        except KeyboardInterrupt:
            print("Consumer 종료")
        finally:
            self.kafka_consumer.close()
            
    def close(self):
        self.kafka_producer.close()
        
if __name__ == "__main__":
    import os
    # 프로젝트 루트 기준 test/CNSRREQ.json (실행 위치와 무관)
    _root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    _path = os.path.join(_root, 'test', 'CNSRREQ.json')
    kafka_load = KakfaLoad(topic='test')
    with open(_path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    for item in data:
        kafka_load.load(item)
    kafka_load.close()