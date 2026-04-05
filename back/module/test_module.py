def select_top10(stocks):
    filtered = []

    for s in stocks:
        if s["거래량"] > 1000000 and abs(s["등락률"]) > 2:
            filtered.append(s)

    filtered.sort(key=lambda x: x["거래량"], reverse=True)

    return filtered[:10]

market_state = {}

def process_tick(data):

    code = data["종목코드"]

    if code not in market_state:
        market_state[code] = []

    market_state[code].append({
        "price": int(data["현재가"]),
        "volume": int(data["누적거래량"])
    })

    if len(market_state[code]) > 100:
        market_state[code].pop(0)

    run_strategy(code)

position = {}

def run_strategy(code):

    ticks = market_state[code]

    if len(ticks) < 20:
        return

    prices = [t["price"] for t in ticks]

    current = prices[-1]
    avg20 = sum(prices[-20:]) / 20

    # 매수
    if code not in position:
        if current > avg20:
            buy(code, current)

    # 매도
    else:
        entry = position[code]

        if current >= entry * 1.02:
            sell(code, current)

        elif current <= entry * 0.99:
            sell(code, current)