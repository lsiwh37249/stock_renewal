import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
handler = logging.StreamHandler()
handler.setFormatter(formatter)
logger.addHandler(handler)


from openapi.kiwoom.etl.KakfaLoad import KakfaLoad

class KiwTransform:
    kafka_load = KakfaLoad(topic='test')
    
    async def CNSRREQ_transform(self, response):
        logger.info("CNSRREQ_transform 전처리 시작")
        for per_stock_info_map in response.get("data", []):
            종목코드 = per_stock_info_map["9001"].replace("_AL", "").replace("A", "")
            종목명 = per_stock_info_map["302"]
            현재가 = per_stock_info_map["10"]
            전일대비기호 = per_stock_info_map["25"]
            전일대비 = per_stock_info_map["11"]
            등락율 = per_stock_info_map["12"]
            누적거래량 = per_stock_info_map["13"]
            시가 = per_stock_info_map["16"]
            고가 = per_stock_info_map["17"]
            저가 = per_stock_info_map["18"]
            data = {
                "데이터ID": "CNSRREQ",
                "종목코드": 종목코드,
                "종목명": 종목명,
                "현재가": 현재가,
                "전일대비기호": 전일대비기호,
                "전일대비": 전일대비,
                "등락율": 등락율,
                "누적거래량": 누적거래량,
                "시가": 시가,
                "고가": 고가,
                "저가": 저가
            }
            #logger.info(data)  # logger 미정의 시 주석 처리
            self.kafka_load.load(data)

    