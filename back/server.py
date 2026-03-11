from re import L
import sys
import os

from openapi.kiwoom.KiwModule import kiwoom_get_access_token, kiwoom_buy_stock, kiwoom_get_con_list_data, kiwoom_get_che_data
import asyncio
from openapi.kiwoom.external.KiwWebSocketCS import KiwWebSocketCS
from openapi.kiwoom.etl.KakfaLoad import KakfaLoad
is_auto_trade_status = False

def token():
    kiwoom_get_access_token()

def buy_stock(stock_code, quantity,price, order_type, condition_price):
    # 주식 매수
    kiwoom_buy_stock(stock_code=stock_code, quantity=quantity, price=price, order_type=order_type, condition_price=condition_price)

# 주식 매도
def sell_stock(stock_code, quantity):
    pass

# 체결 정보 조회
async def get_che_data():
    await kiwoom_get_che_data()
    
# 조건 목록 조회
async def get_con_list_data(condition_name):
    await kiwoom_get_con_list_data(condition_name)

async def get_data_from_kafka():
    kafka_load = KakfaLoad(topic='test')

    while True:
        records = kafka_load.get_data()
        for tp, messages in records.items():
            for message in messages:
                print("Received:", message.value)
        await asyncio.sleep(0.1)

# 자동 매매 실행
async def run_auto_trade():
    con_list_data = await get_con_list_data("창원개미_신고가매매")
    await get_data_from_kafka()
    for con_data in con_list_data:
        print(f"주식 구매매")
        #buy_stock(stock_code=con_data['stock_code'], quantity=1, price='', order_type='시장가', condition_price='')
    await asyncio.sleep(1)

# 자동 매매 켜기
async def turn_on_auto_trade():
    if (is_auto_trade_status):
        turn_on_auto_trade_status = True
        run_auto_trade()
    else:
        run_auto_trade()
    

if __name__ == "__main__":
    token()
    #buy_stock(stock_code='005930', quantity=1, price='', order_type='시장가', condition_price='')
    #asyncio.run(get_che_data())
    asyncio.run(get_con_list_data("창원개미_신고가매매"))
    #asyncio.run(run_auto_trade())