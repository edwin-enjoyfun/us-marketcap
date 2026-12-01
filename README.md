# S&P 500 · 나스닥 100 시가총액 상위 100위 일자별 조회 웹사이트

API 키나 별도 유료 서버 없이 **GitHub Pages + GitHub Actions**로 무료 운영할 수 있는 자동 갱신 웹사이트 패키지입니다.
Public(공개) 저장소에 올리면 **다른 사람들도 링크만 열어 로그인이나 API 키 없이 최신 실제 시가총액·주가 데이터를 조회**할 수 있습니다.

## 5분 배포 방법 (코딩 불필요)

1. **GitHub 공개 저장소 만들기**
   - [GitHub](https://github.com/new)에서 새 저장소를 생성합니다.
   - 공개 범위는 반드시 **Public**으로 선택하세요. (무료 GitHub Pages + 외부 공유 필수 조건)

2. **파일 전체 업로드**
   - 이 ZIP 파일의 압축을 푼 뒤, 내부의 모든 파일과 폴더(`.github/workflows/update-data.yml`, `index.html`, `scripts/`, `data/`, `requirements.txt`)를 저장소 최상단에 업로드(또는 `git push`)합니다.
   - 주의: `.github` 폴더는 숨김 폴더이므로 압축 해제 후 숨김 파일 표시를 켜고 함께 올려야 자동 수집이 동작합니다.

3. **GitHub Pages 웹사이트 켜기**
   - 저장소 상단 **Settings → Pages**로 이동합니다.
   - **Build and deployment → Source**를 `Deploy from a branch`로 두고, **Branch**를 `main` / `/ (root)`로 선택한 뒤 **Save**를 누릅니다.
   - 1~2분 뒤 상단에 공개 웹 주소(`https://<내아이디>.github.io/<저장소이름>/`)가 생성됩니다.

4. **첫 실데이터 수집 실행 (1회 수동 트리거)**
   - 저장소 상단 **Actions** 탭 → 좌측 **Update Market Cap Data** → 우측 **Run workflow** 버튼을 누릅니다.
   - 약 1분 후 `data/marketcap_daily.json`이 자동 생성·저장되며, 이후부터는 **매주 화~토 오전 7시(한국시간, 미국 장 마감 직후)**에 자동으로 최신 거래일 데이터가 누적 업데이트됩니다.

5. **공유하기**
   - 생성된 `https://<내아이디>.github.io/<저장소이름>/` 주소를 팀원이나 지인에게 공유하면 누구나 바로 조회할 수 있습니다.
