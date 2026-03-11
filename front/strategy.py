import sys
import os

# 프로젝트 루트를 path에 추가 (front/에서 단독 실행 시)
_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _root not in sys.path:
    sys.path.insert(0, _root)

from openapi.kiwoom.etl.KakfaLoad import KakfaLoad

def get_data():
    kafka_load = KakfaLoad(topic='test')
    # consumer로 토픽에서 메시지 가져오기 (최대 100건, 5초 대기)
    messages = kafka_load.kafka_consumer(topic='test')

    print(f"수신: {len(messages)}건")
    if not messages:
        print("(토픽에 메시지가 없거나 Kafka(localhost:9092) 미실행/연결 실패일 수 있음)")
    for msg in messages:
        print(msg)
    kafka_load.close()
    

def process_message(data):
    print("수신 데이터:", data)
    # 여기서 전략 로직, DB 저장, Redis push 등 수행

def get_data_stream():
    kafka_load = KakfaLoad(topic='test')
    kafka_load.stream_test(process_message)



if __name__ == "__main__":
    #get_data()
    get_data_stream()