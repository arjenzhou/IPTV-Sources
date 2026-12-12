#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import hashlib
import html
import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

import requests

logger = logging.getLogger("IPTV-Collector")

_SCHEME_RE = re.compile(r"^(https?|rtmps?|rtsp)://", re.IGNORECASE)
_MULTI_URL_SPLIT_RE = re.compile(r"(?:#|;)(?=(?:https?|rtmps?|rtsp)://)", re.IGNORECASE)
_TRANSIENT_ERRORS = (
    requests.exceptions.SSLError,
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
)


def clean_stream_urls(raw_url):
    """清洗并拆分直播源 URL：
    - 拆分 `#` / `;` 拼接的多条 URL（如 `http://a.m3u8#http://b.m3u8`）
    - 去除中文源常见的 `$线路标注` 后缀（如 `$江苏电信11`、`$LR•IPV4`）
    - 去除末尾残留的 `#`、空白字符、引号
    返回合法 URL 列表（保留顺序并去重）。
    """
    if not raw_url:
        return []
    raw = html.unescape(raw_url).strip().strip('"').strip("'")
    if not raw:
        return []

    parts = _MULTI_URL_SPLIT_RE.split(raw)
    cleaned = []
    seen = set()
    for part in parts:
        u = part.strip()
        # 去掉 $线路备注（仅在 scheme://host 之后截断）
        if "$" in u:
            u = u.split("$", 1)[0].strip()
        # 去掉末尾多余的 #（无片段意义）
        u = u.rstrip("#").strip()
        if not u or not _SCHEME_RE.match(u):
            continue
        try:
            parsed = urlparse(u)
            if not parsed.hostname:
                continue
        except Exception:
            continue
        if u not in seen:
            seen.add(u)
            cleaned.append(u)
    return cleaned


class IPTVSourceCollector:
    def __init__(self, config):
        self.config = config
        self.sources_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "sources")
        os.makedirs(self.sources_dir, exist_ok=True)
        self.cache_meta_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "data", "source_cache.json"
        )
        self._cache_lock = threading.Lock()
        try:
            with open(self.cache_meta_path, encoding="utf-8") as f:
                self._cache_meta = json.load(f)
        except Exception:
            self._cache_meta = {}

    def _save_cache_meta(self):
        with self._cache_lock:
            tmp_path = self.cache_meta_path + ".tmp"
            try:
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump(self._cache_meta, f, ensure_ascii=False, indent=2)
                os.replace(tmp_path, self.cache_meta_path)
            except Exception as e:
                logger.warning(f"保存源缓存元数据失败: {e}")

    def collect(self):
        """收集所有配置的直播源"""
        logger.info("开始收集直播源...")
        collected_files = []

        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = {
                executor.submit(self._download_source, source_url): source_url
                for source_url in self.config["sources"]
            }
            for future, source_url in futures.items():
                try:
                    result = future.result()
                    if result:
                        collected_files.append(result)
                except Exception as e:
                    logger.error(f"下载源失败: {source_url}, 错误: {e}")

        logger.info(f"收集完成, 共 {len(collected_files)}/{len(self.config['sources'])} 个文件")
        return collected_files

    def _fallback_cache(self, local_path, source_url, reason):
        """下载偶发失败时复用近期本地缓存（7天内），避免单次网络抖动清空频道"""
        if os.path.exists(local_path):
            age_days = (time.time() - os.path.getmtime(local_path)) / 86400.0
            if age_days <= 7 and os.path.getsize(local_path) > 32:
                logger.warning(f"源下载异常({reason})，复用 {age_days:.1f} 天前缓存: {source_url}")
                return local_path
        return None

    def _download_source(self, source_url):
        """下载单个源，返回本地文件路径或 None"""
        filename = self._get_filename_from_url(source_url)
        local_path = os.path.join(self.sources_dir, filename)

        try:
            logger.info(f"下载源: {source_url}")
            headers = {
                "User-Agent": self.config.get("user_agent", "Mozilla/5.0"),
                "Accept": "*/*",
            }
            with self._cache_lock:
                meta = dict(self._cache_meta.get(source_url, {}))

            if os.path.exists(local_path) and os.path.getsize(local_path) > 32:
                if meta.get("etag"):
                    headers["If-None-Match"] = meta["etag"]
                if meta.get("last_modified"):
                    headers["If-Modified-Since"] = meta["last_modified"]

            max_retries = max(0, int(self.config.get("download_retries", 2)))
            retry_backoff = float(self.config.get("download_retry_backoff", 1.5))
            response = None
            last_err = None
            for attempt in range(max_retries + 1):
                try:
                    response = requests.get(
                        source_url,
                        headers=headers,
                        timeout=30,
                        allow_redirects=True,
                    )
                    last_err = None
                    break
                except _TRANSIENT_ERRORS as e:
                    last_err = e
                    if attempt < max_retries:
                        delay = retry_backoff * (attempt + 1)
                        logger.warning(
                            f"下载源瞬时异常({type(e).__name__})，{delay:.1f}s 后第 {attempt + 1}/{max_retries} 次重试: {source_url}"
                        )
                        time.sleep(delay)
                    else:
                        logger.error(f"下载源重试耗尽({type(e).__name__}): {source_url}, 错误: {e}")

            if last_err is not None or response is None:
                return self._fallback_cache(
                    local_path,
                    source_url,
                    type(last_err).__name__ if last_err is not None else "request_failed",
                )

            if response.status_code == 304 and os.path.exists(local_path):
                try:
                    os.utime(local_path, None)
                except OSError as e:
                    logger.warning(f"刷新 304 缓存 mtime 失败: {local_path}, 错误: {e}")
                logger.info(f"源未变化(304)，复用缓存并刷新 mtime: {source_url}")
                return local_path

            if response.status_code != 200:
                logger.error(f"下载源失败: {source_url}, 状态码: {response.status_code}")
                return self._fallback_cache(local_path, source_url, f"HTTP {response.status_code}")

            # 正确处理 UTF-8 / BOM
            response.encoding = response.apparent_encoding or "utf-8"
            content = response.text.lstrip("\ufeff")
            stripped = content.lstrip()

            is_m3u = stripped.startswith("#EXTM3U")
            is_txt = (not is_m3u) and self._is_txt_channel_list(content)

            if not stripped or (not is_m3u and not is_txt):
                logger.warning(f"无效的直播源文件: {source_url}")
                return self._fallback_cache(local_path, source_url, "invalid_format")

            if is_txt:
                content = self._convert_txt_to_m3u(content)

            tmp_path = local_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                f.write(content)
            os.replace(tmp_path, local_path)

            with self._cache_lock:
                self._cache_meta[source_url] = {
                    "etag": response.headers.get("ETag", ""),
                    "last_modified": response.headers.get("Last-Modified", ""),
                }
            self._save_cache_meta()
            logger.info(f"成功下载源到: {local_path}")
            return local_path

        except Exception as e:
            logger.error(f"处理源失败: {source_url}, 错误: {e}")
            return self._fallback_cache(local_path, source_url, type(e).__name__)

    def _get_filename_from_url(self, url):
        """从 URL 生成稳定、安全的本地缓存文件名"""
        parsed = urlparse(url)
        path = parsed.path.strip("/")
        filename = os.path.basename(path)
        if not filename or "." not in filename:
            filename = (filename or "source") + ".m3u"

        digest = hashlib.md5(url.encode("utf-8")).hexdigest()[:10]
        host_parts = parsed.netloc.split(".")
        domain = host_parts[-2] if len(host_parts) > 1 else parsed.netloc
        domain = domain.replace("-", "_").replace(".", "_")
        safe_filename = f"{domain}_{digest}_{filename}"
        return re.sub(r"[^\w.-]", "_", safe_filename)

    def _is_txt_channel_list(self, content):
        """检查内容是否为 TXT 格式的频道列表（支持 #genre# 分组）"""
        if not content:
            return False
        checked = 0
        for raw_line in content.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            checked += 1
            if "#genre#" in line:
                return True
            if "," in line:
                _, rhs = line.split(",", 1)
                if _SCHEME_RE.match(rhs.strip()):
                    return True
            if checked >= 60:
                break
        return False

    def _convert_txt_to_m3u(self, content):
        """将 TXT 频道列表转换为标准 M3U：
        - 保留 `分组名,#genre#` 为 `group-title`
        - 拆分 `#` / `;` 拼接的多 URL，剥离 `$线路标注`
        - 跳过无频道名的裸 URL（避免产生 Unknown Channel）
        """
        out_lines = ["#EXTM3U"]
        current_group = ""

        for raw_line in content.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue

            if ",#genre#" in line or line.endswith("#genre#"):
                grp = line.split(",", 1)[0].strip().replace('"', "")
                current_group = grp
                continue

            if "," not in line:
                continue

            channel_name, url_part = line.split(",", 1)
            channel_name = channel_name.strip()
            if not channel_name:
                continue

            urls = clean_stream_urls(url_part)
            if not urls:
                continue

            group_attr = f' group-title="{current_group}"' if current_group else ""
            for u in urls:
                out_lines.append(f"#EXTINF:-1{group_attr},{channel_name}")
                out_lines.append(u)

        return "\n".join(out_lines) + "\n"
