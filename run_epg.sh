#!/bin/bash
# 轻量 EPG 定时刷新包装：日志限容 + 独立并发锁（不与 run.sh 冲突）
set -uo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/bin:$PWD/venv/bin:$PATH"
export TZ=Asia/Shanghai
mkdir -p data/output data/epg_cache logs

# 控制 logs/epg.log 体积（超过 5MB 时截断保留最新 5000 行）
if [ -f logs/epg.log ] && [ "$(stat -c%s logs/epg.log 2>/dev/null || echo 0)" -gt 5242880 ]; then
  tail -n 5000 logs/epg.log > logs/epg.log.tmp && mv logs/epg.log.tmp logs/epg.log
fi

echo "=== epg start $(date '+%F %T') ===" >> logs/epg.log
( flock -n 9 || { echo "another epg instance running, skip" >> logs/epg.log; exit 0; }
  python3 epg_builder.py --force "$@" >> logs/epg.log 2>&1
  rc=$?
  echo "=== epg exit $rc at $(date '+%F %T') ===" >> logs/epg.log
  exit "$rc"
) 9> logs/.epg.lock
