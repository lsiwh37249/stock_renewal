import asyncio
from openapi.kiwoom.etl.KakfaLoad import KakfaLoad

async def run_auto_trade():
    kafka_load = KakfaLoad(topic='test')
    print("run_auto_trade 시작")
    while True:
        print("run_auto_trade 대기")
        records = kafka_load.get_data()
        for tp, messages in records.items():
            print("run_auto_trade 메시지 수신")
            for message in messages:
                print("Received:", message)
                # 여기서 매수 로직 실행
                # buy_stock(
                #     stock_code=message['종목코드'],
                #     quantity=1,
                #     price='',
                #     order_type='시장가',
                #     condition_price=''
                # )
        await asyncio.sleep(0.1)

if __name__ == "__main__":
    asyncio.run(run_auto_trade())