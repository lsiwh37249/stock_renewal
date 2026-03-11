from re import M
from .external.KiwRestApi import fn_au10001, fn_ka00001, fn_kt10000
import asyncio 
import websockets
import json
from .external.KiwWebSocketCS import KiwWebSocketCS
import os
MY_ACCESS_TOKEN = ''

def kiwoom_get_access_token():
    # 접근 토큰 발급
    print(os.getenv('MOCK_KIWOOM_APPKEY'))
    print(os.getenv('MOCK_KIWOOM_APPSECRETKEY'))
    # 1. 요청 데이터
    params = {
        'grant_type': 'client_credentials',  # grant_type
        'appkey': os.getenv('MOCK_KIWOOM_APPKEY'),  # 앱키
        'secretkey': os.getenv('MOCK_KIWOOM_APPSECRETKEY'),  # 시크릿키
    }
    # 2. API 실행
    
    MY_ACCESS_TOKEN = fn_au10001(data=params)

    # 2. 요청 데이터
    params = {
    }

    # 3. API 실행
    fn_ka00001(token=MY_ACCESS_TOKEN, data=params)

    # next-key, cont-yn 값이 있을 경우
    # fn_ka00001(token=MY_ACCESS_TOKEN, data=params, cont_yn='Y', next_key='nextkey..')

def kiwoom_buy_stock(stock_code, quantity, price, order_type, condition_price):
    # 1. 토큰 설정
    MY_ACCESS_TOKEN = ''
    with open('/home/kim/code/stock_renewal/config/token.json', 'r') as f:
        MY_ACCESS_TOKEN = json.load(f).get('token')

    # 2. 요청 데이터
    # params = {
    #   'dmst_stex_tp': 'KRX', # 국내거래소구분 KRX,NXT,SOR
    #   'stk_cd': '005930', # 종목코드 
    #   'ord_qty': '1', # 주문수량 
    #   'ord_uv': '', # 주문단가 
    #   'trde_tp': '3', # 매매구분 0:보통 , 3:시장가 , 5:조건부지정가 , 81:장마감후시간외 , 61:장시작전시간외, 62:시간외단일가 , 6:최유리지정가 , 7:최우선지정가 , 10:보통(IOC) , 13:시장가(IOC) , 16:최유리(IOC) , 20:보통(FOK) , 23:시장가(FOK) , 26:최유리(FOK) , 28:스톱지정가,29:중간가,30:중간가(IOC),31:중간가(FOK)
    #   'cond_uv': '', # 조건단가 
    # }
    trde_tp = ''
    if order_type == '시장가':
        trde_tp = '3'  
    elif order_type == '보통':
        trde_tp = '0'
    elif order_type == '조건부지정가':
        trde_tp = '5'
    elif order_type == '장마감후시간외':
        trde_tp = '81'
    elif order_type == '장시작전시간외':
        trde_tp = '61'
    elif order_type == '시간외단일가':
        trde_tp = '62'

    params = {
        'dmst_stex_tp': 'KRX', # 국내거래소구분 KRX,NXT,SOR
        'stk_cd': str(stock_code), # 종목코드 
        'ord_qty': str(quantity), # 주문수량 
        'ord_uv': str(price) if price is not None else '', # 주문단가 
        'trde_tp': trde_tp, # 매매구분 0:보통 , 3:시장가 , 5:조건부지정가 , 81:장마감후시간외 , 61:장시작전시간외, 62:시간외단일가 , 6:최유리지정가 , 7:최우선지정가 , 10:보통(IOC) , 13:시장가(IOC) , 16:최유리(IOC) , 20:보통(FOK) , 23:시장가(FOK) , 26:최유리(FOK) , 28:스톱지정가,29:중간가,30:중간가(IOC),31:중간가(FOK)
        'cond_uv': str(condition_price) if condition_price is not None else '', # 조건단가 
    }
    # 3. API 실행
    fn_kt10000(token=MY_ACCESS_TOKEN, data=params)

    # next-key, cont-yn 값이 있을 경우
    # fn_kt10000(token=MY_ACCESS_TOKEN, data=params, cont_yn='Y', next_key='nextkey..')

# 체결 정보
async def kiwoom_get_che_data():
    SOCKET_URL = 'wss://api.kiwoom.com:10000/api/dostk/websocket'
    
    # WebSocketClient 전역 변수 선언
    websocket_client = KiwWebSocketCS(SOCKET_URL)

    # WebSocket 클라이언트를 백그라운드에서 실행합니다.
    receive_task = asyncio.create_task(websocket_client.run())

    # 실시간 항목 등록
    await asyncio.sleep(1)
    await websocket_client.send_message({ 
        'trnm': 'REG', # 서비스명
        'grp_no': '1', # 그룹번호
        'refresh': '1', # 기존등록유지여부
        'data': [{ # 실시간 등록 리스트
            'item': [''], # 실시간 등록 요소
            'type': ['00'], # 실시간 항목
        }]
    })

  # 수신 작업이 종료될 때까지 대기
    await receive_task

async def kiwoom_get_con_list_data(condition_name):
    # WebSocketClient 전역 변수 선언
    
    websocket_client = KiwWebSocketCS(condition_name)

    # WebSocket 클라이언트를 백그라운드에서 실행합니다.
    receive_task = asyncio.create_task(websocket_client.run())

    # 실시간 항목 등록
    await asyncio.sleep(1)
    for i in range(10):
        await websocket_client.send_message({ 
            'trnm': 'CNSRLST', # TR명
        })
        await asyncio.sleep(2)

    # 수신 작업이 종료될 때까지 대기
    await receive_task
 