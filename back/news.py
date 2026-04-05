import feedparser
import trafilatura
from collections import defaultdict
import pandas as pd

from sumy.parsers.plaintext import PlaintextParser
from sumy.nlp.tokenizers import Tokenizer
from sumy.summarizers.lex_rank import LexRankSummarizer


def summarize(text, n=2):

    parser = PlaintextParser.from_string(text, Tokenizer("korean"))
    summarizer = LexRankSummarizer()

    summary = summarizer(parser.document, n)

    return " ".join(str(sentence) for sentence in summary)

def load_companies():
    df = pd.read_excel('data_5033_20260308.xlsx')
    df = df[['한글 종목명','한글 종목약명']]
    df.columns = ['name', 'alias']
    # list로 변경
    return df['name'].tolist() + df['alias'].tolist()

# 관심 기업 로드하기
companies = load_companies()

# 간단한 뉴스 점수 키워드
positive_words = [
    "돌파","확대","증가","신기록","투자","턴어라운드","흑자","성장"
]

negative_words = [
    "적자","감소","하락","위기","리콜","규제","손실"
]


rss_urls = [
    "https://www.hankyung.com/feed/economy",
    "https://www.hankyung.com/feed/finance",
]


# 기업 점수
company_score = defaultdict(int)


for url in rss_urls:

    feed = feedparser.parse(url)

    for entry in feed.entries:

        try:

            html = trafilatura.fetch_url(entry.link)

            if not html:
                continue

            text = trafilatura.extract(html)

            if not text:
                continue

            summary = summarize(text)

            article_text = entry.title + " " + summary

            print("================================")
            print(entry.title)

            # 기업 추출
            found_companies = []

            for c in companies:
                if c in article_text:
                    found_companies.append(c)

            # 뉴스 점수 계산
            score = 0

            for w in positive_words:
                if w in article_text:
                    score += 1

            for w in negative_words:
                if w in article_text:
                    score -= 1

            print("요약:", summary)
            print("기업:", found_companies)
            print("기사 점수:", score)

            # 기업 점수 누적
            for c in found_companies:
                company_score[c] += score

        except:
            continue


print("\n====================")
print("오늘 뉴스 점수")

sorted_scores = sorted(company_score.items(), key=lambda x: x[1], reverse=True)

for company, score in sorted_scores:
    print(company, score)
