# calculator.py 파일에서 add와 subtract 함수를 불러옴
from get_cafeteria import get_today_time, crowler

# 'add' 함수 하나만 테스트하는 함수
def test_today_time():
    assert get_today_time() == 1757343600

# 'subtract' 함수 하나만 테스트하는 함수
def test_crolwer():
    assert crowler(5, 3) == 2
    assert crowler(10, 5) == 5