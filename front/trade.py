import sys
import os

from openapi.kiwoom.KiwModule import kiwoom_get_access_token, kiwoom_buy_stock, kiwoom_get_con_list_data, kiwoom_get_che_data
import asyncio
from openapi.kiwoom.external.KiwWebSocketCS import KiwWebSocketCS

def token():
    kiwoom_get_access_token()

def buy_stock(stock_code, quantity,price, order_type, condition_price):
    # 주식 매수
    kiwoom_buy_stock(stock_code=stock_code, quantity=quantity, price=price, order_type=order_type, condition_price=condition_price)

def sell_stock(stock_code, quantity):
    pass

async def get_che_data():
    await kiwoom_get_che_data()
    
async def get_con_list_data():
    await kiwoom_get_con_list_data()


if __name__ == "__main__":
    token()
    #buy_stock(stock_code='005930', quantity=1, price='', order_type='시장가', condition_price='')
    asyncio.run(get_che_data())
    #asyncio.run(get_con_list_data())