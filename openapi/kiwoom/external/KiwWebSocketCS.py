import asyncio
from shutil import make_archive 
import websockets
import json
import logging
import os
from openapi.kiwoom.etl.KiwTransform import KiwTransform
from .KiwRestApi import fn_au10001, fn_ka00001
#from Queue import kiw_con_sch_queue

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
handler = logging.StreamHandler()
handler.setFormatter(formatter)
logger.addHandler(handler)
# socket 정보
SOCKET_URL = 'wss://mockapi.kiwoom.com:10000/api/dostk/websocket'  # 모의투자 접속 URL
#SOCKET_URL = 'wss://api.kiwoom.com:10000/api/dostk/websocket'  # 접속 URL

MY_ACCESS_TOKEN = None  # 고객 Access Token

class KiwWebSocketCS:
	def __init__(self, target_condition_name):
		self.uri = SOCKET_URL
		self.websocket = None
		self.connected = False
		self.keep_running = True
		self.condition_name_to_idx_dict = {}
		self.target_condition_name = target_condition_name
		self.transform = KiwTransform()

	def get_access_token(self):
		global MY_ACCESS_TOKEN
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
		params = {}
		# 3. API 실행
		fn_ka00001(token=MY_ACCESS_TOKEN, data=params)

	# WebSocket 서버에 연결합니다.
	async def connect(self):
		try:
			self.websocket = await websockets.connect(self.uri)
			self.connected = True
			print("서버와 연결을 시도 중입니다.")

			# 로그인 패킷: 토큰이 없으면 config/token.json에서 로드
			token = MY_ACCESS_TOKEN
			if not token and os.path.isfile('/home/kim/code/stock_renewal/config/token.json'):
				with open('/home/kim/code/stock_renewal/config/token.json', 'r') as f:
					token = json.load(f).get('token')
			param = {
				'trnm': 'LOGIN',
				'token': token or ''
			}

			print('실시간 시세 서버로 로그인 패킷을 전송합니다.')
			# 웹소켓 연결 시 로그인 정보 전달
			await self.send_message(message=param)

		except Exception as e:
			print(f'Connection error: {e}')
			self.connected = False

	# 서버에 메시지를 보냅니다. 연결이 없다면 자동으로 연결합니다.
	async def send_message(self, message):
		if not self.connected:
			await self.connect()  # 연결이 끊어졌다면 재연결
		if self.connected:
			# message가 문자열이 아니면 JSON으로 직렬화
			if not isinstance(message, str):
				message = json.dumps(message)

		await self.websocket.send(message)
		print(f'Message sent: {message}')

	# 조건검색 결과 요청
	async def req_condition_general_result(self, condition_name):
		condition_idx = self.condition_name_to_idx_dict[condition_name]
		logger.info(f'조건검색 결과 요청: {condition_name}, {condition_idx}')
		await self.send_message({
			'trnm': 'CNSRREQ',
			'seq': f'{condition_idx}',
			'search_type': '0',
			'stex_tp': 'K',
			'cont_yn': 'N',
			'next_key': ''
		})
  
	# 서버에서 오는 메시지를 수신하여 출력합니다.
	async def receive_messages(self):
		while self.keep_running:
			try:
				# 서버로부터 수신한 메시지를 JSON 형식으로 파싱
				response = json.loads(await self.websocket.recv())

				# 메시지 유형이 LOGIN일 경우 로그인 시도 결과 체크
				if response.get('trnm') == 'LOGIN':
					if response.get('return_code') != 0:
						print('로그인 실패하였습니다. : ', response.get('return_msg'))
						await self.disconnect()
					else:
						print('로그인 성공하였습니다.')

				# 메시지 유형이 PING일 경우 수신값 그대로 송신
				elif response.get('trnm') == 'PING':
					await self.send_message(response)

				elif response.get('trnm') == 'CNSRLST':
					print(f'조건식 목록 수신: {response}')
					for condition_idx, condition_name in response.get("data", []):
						logger.info(f'조건식 목록 수신: {condition_idx}, {condition_name}')
						self.condition_name_to_idx_dict[condition_name] = condition_idx
						if condition_name == self.target_condition_name:
							await self.req_condition_general_result(condition_name)
				
				elif response.get('trnm') == 'CNSRREQ':
					#print(f'조건검색 결과 수신: {response}')
					await self.transform.CNSRREQ_transform(response)
     
				elif response.get('trnm') == 'CNSRCLR':
					print(f'조건식 해제 결과 수신: {response}')

			except websockets.ConnectionClosed:
				print('Connection closed by the server')
				self.connected = False
				await self.websocket.close()

	# WebSocket 실행
	async def run(self):
		await self.connect()
		await self.receive_messages()

	# WebSocket 연결 종료
	async def disconnect(self):
		self.keep_running = False
		if self.connected and self.websocket:
			await self.websocket.close()
			self.connected = False
			print('Disconnected from WebSocket server')

async def main():
	# WebSocketClient 전역 변수 선언
    condition_name = "창원개미_신고가매매"
    websocket_client = KiwWebSocketCS(condition_name)

	# WebSocket 클라이언트를 백그라운드에서 실행합니다.
    receive_task = asyncio.create_task(websocket_client.run())

	# 실시간 항목 등록
    await asyncio.sleep(1)
    await websocket_client.send_message({ 
		'trnm': 'CNSRLST', # TR명
	})

	# 수신 작업이 종료될 때까지 대기
    await receive_task

# asyncio로 프로그램을 실행합니다.
if __name__ == '__main__':
	asyncio.run(main())
