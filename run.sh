#!/bin/bash
# 本地运行包装：日志限容 + 并发防重入 + 产物近 7 天快照
set -uo pipefail
cd "$(dirname "$0")"
export PATH="$HOME/bin:$PWD/venv/bin:$PATH"
export TZ=Asia/Shanghai
mkdir -p data/output/snapshots data/sources data/epg_cache logs

# 清理 14 天未更新的过期源文件缓存与 7 天前产物快照
find data/sources -type f -mtime +14 -delete 2>/dev/null || true
find data/output/snapshots -type f -mtime +7 -delete 2>/dev/null || true

# 控制 run.log 体积（超过 5MB 时截断保留最新 5000 行）
if [ -f logs/run.log ] && [ "$(stat -c%s logs/run.log 2>/dev/null || echo 0)" -gt 5242880 ]; then
  tail -n 5000 logs/run.log > logs/run.log.tmp && mv logs/run.log.tmp logs/run.log
fi

echo "=== start $(date '+%F %T') ===" >> logs/run.log
( flock -n 9 || { echo "another instance running, skip" >> logs/run.log; exit 0; }
  python3 main.py "$@" >> logs/run.log 2>&1
  rc=$?
  if [ "$rc" -eq 0 ] && [ -s data/output/iptv_collection.m3u ]; then
    cp -f data/output/iptv_collection.m3u "data/output/snapshots/iptv_$(date '+%F_%H%M').m3u"
  fi
  echo "=== exit $rc at $(date '+%F %T') ===" >> logs/run.log
) 9> logs/.lock
