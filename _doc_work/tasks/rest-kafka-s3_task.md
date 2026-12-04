---
title: REST → Kafka → S3 작업 목록
issue: https://github.com/sonly444/newProject/issues/1
plan: _doc_work/plan/rest-kafka-s3_plan.md
---

- [x] 서버 상태 확인 — rest · kafka 컨테이너, EC2 역할 S3 쓰기(`newProject/` 시험 쓰기 · 삭제), REST 전량 10028
- [x] 설계 문서 `_doc_arch/rest-kafka-s3.md`
- [x] `np/config.py` — env.sh 값 + newProject 전용 이름
- [x] `np/rest.py` — 429 Retry-After · 5xx 백오프 5회 · 400/403/404 즉시 실패
- [x] `np/hwm.py` — 원자적 저장 · 겹침 시작점 · HWM 후퇴 방지
- [x] `np/producer.py` — 페이지별 flush 후 실패 0 일 때만 HWM 저장
- [x] `np/consumer.py` — offset 범위 파일 이름 · DLQ · 업로드 뒤 커밋
- [x] `np/verify.py` — id 별 최신으로 접어 REST 전량과 대조
- [x] 단위 시험 14개 통과
- [x] 토픽 `s02.np.readings` (파티션 3) 생성
- [x] E2E ① 초기 이관 ② 멱등 재실행 ③ 증분 ④ 늦은 도착 ⑤ 5xx ⑥ Kafka 실패 ⑦ S3 실패
- [x] README · 보고서
- [x] 커밋 · push (`Closes #1`)
