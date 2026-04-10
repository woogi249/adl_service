# ADL Monitor Service

Bybit USDT 무기한 선물 시장의 ADL(Auto-Deleveraging) 리스크를 실시간 감시하고, 가격 왜곡을 탐지하는 모니터링 대시보드.

## 서비스 URL

| 구분 | URL |
|------|-----|
| 대시보드 | https://adl.hulleee.win/adl |
| 백엔드 API | https://adl-api.hulleee.win |

---

## 핵심 기능

### 1. 실시간 ADL 경고

Bybit의 모든 USDT 무기한 선물 종목을 실시간 모니터링하여, 8시간 내 고점 대비 25% 이상 하락한 종목을 즉시 경고합니다.

- 8시간 롤링 고점 추적
- 25% 이상 낙폭 시 **Bybit ADL** 경고 표시
- 실시간 WebSocket 스트림으로 지연 없는 알림

### 2. ADL 후보 탐지 (Candidate Scoring)

ADL 경고 전 단계에서 위험 가능성이 높은 종목을 사전에 포착하는 점수 시스템.

| 조건 | 점수 |
|------|------|
| Drawdown 5~10% | +1 |
| Drawdown 10~15% | +2 |
| 신규 상장 (30일 이내) | +1 |
| 펀딩비 abs >= 0.03% | +1 |
| 펀딩비 abs >= 0.05% | +2 |
| Mark-Last Gap 0.3~1.0% | +1 |

총 7점 만점. 기본 2점 이상 표시, 사용자가 1~7 범위로 조절 가능.

### 3. 가짜 갭 탐지 (Fake Gap Detection)

Bybit에서만 발생하는 가격 왜곡을 Binance 교차검증으로 식별합니다.

- Mark-Last 가격 괴리 1% 이상 발생 시 자동 트리거
- Binance OI(미결제약정) 변동률 확인
- Binance OI 변동 0.5% 미만이면 **Bybit Only** (가짜 갭) 판정
- 종목당 30초 쿨다운으로 API 과부하 방지

### 4. 종목 상세 분석 (토글 패널)

테이블에서 종목 행 클릭 시 확장 패널을 통해 심층 분석 제공.

- **30분 가격 차트**: Last(흰), Mark(cyan), Index(보라) 3개 시계열 라인
- **Liquidity Depth**: Bid/Ask 1%, 3% 범위 유동성 분포
- **ADL Risk Score**: Drawdown, Funding Rate, Gap 기반 0~100 위험 점수
- Mark/Index와 Last 간 괴리율(%) 실시간 표시

### 5. 필터 및 정렬

- **필터**: All / ADL Warning / Fake Gap / Candidate / New Listing
- **정렬**: 모든 컬럼 오름차순/내림차순 클릭 정렬
- **검색**: 심볼명 실시간 검색
- **Score 임계값**: Candidate 필터에서 최소 점수 조절 (1~7)
- **목록 고정**: 상세 패널 열람 중 행 순서/목록 변동 없음

---

## 데이터 소스

| 데이터 | 소스 | 방식 |
|--------|------|------|
| 실시간 가격 (Last, Mark, Index) | Bybit v5 WebSocket | `tickers.{symbol}` 스트림 |
| 펀딩비, OI, 거래량 | Bybit v5 WebSocket | 동일 스트림 delta 업데이트 |
| 종목 메타데이터 (상장일 등) | Bybit v5 REST | 5분 주기 갱신 |
| 가격 차트 (kline) | Bybit v5 REST | 1분봉, 사용자 요청 시 |
| Mark/Index 차트 | Bybit v5 REST | mark-price-kline, index-price-kline |
| 호가창 (depth) | Bybit v5 REST | 50단계, 10초 주기 |
| OI 교차검증 | Binance fapi REST | 가짜 갭 트리거 시 |
| 거래량 교차검증 | Binance fapi REST | 가짜 갭 트리거 시 |

---

## 기술 스택

| 계층 | 기술 |
|------|------|
| 프론트엔드 | Next.js 16, React 19, Tailwind CSS v4, Recharts |
| 백엔드 | FastAPI (Python 3.11), Redis, WebSocket |
| 인프라 | Docker Compose, Cloudflare Tunnel |
| 호스팅 | Vercel (프론트), Docker + Cloudflare (백엔드) |
| 보안 | WebSocket 토큰 인증, Redis 비밀번호, Rate Limiting, CORS, 심볼 입력 검증 |

---

## 보안

- WebSocket 연결 시 토큰 인증 필수
- 동시 WebSocket 연결 100개 제한
- REST API IP당 120 req/min Rate Limiting
- Redis 비밀번호 인증
- Cloudflare Tunnel로 백엔드 서버 IP 비공개
- 심볼 입력 영숫자 정규식 검증
- CORS 허용 도메인 명시적 지정
