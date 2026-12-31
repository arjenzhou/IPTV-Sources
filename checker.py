#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""直播源三段式检测：
1. 预过滤（无 IPv6 跳过、点播/MP4 过滤、黑名单、跨轮退避）
2. HTTP 预检（按 host 限并发，剔除 HTML/纯文本报错/#EXT-X-ENDLIST 点播）
3. ffprobe 媒体检测（-show_format + -user_agent，提取真实分辨率/码率/音轨/容器类型，剔除点播与超低清）
4. ffmpeg 实播解帧 + 静态画面检测（按画质+稳定性排序，迭代验证直至每个频道凑齐 N 条不同 host 的真活流）
"""

import json
import logging
import random
import re
import socket
import subprocess
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from tqdm import tqdm

logger = logging.getLogger("IPTV-Checker")


def _parse_pdt(value):
    """解析 HLS #EXT-X-PROGRAM-DATE-TIME，返回 Unix 时间戳；失败返回 None。"""
    import datetime
    s = (value or "").strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    m = re.match(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})([+-]\d{2}):?(\d{2})", s)
    if m:
        s = f"{m.group(1)}T{m.group(2)}{m.group(3)}:{m.group(4)}"
    try:
        return datetime.datetime.fromisoformat(s).timestamp()
    except Exception:
        return None


# 明确的点播/静态文件后缀
_VOD_EXTENSIONS = (
    ".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".wmv",
    ".mp3", ".m4a", ".aac", ".flac", ".wav", ".ogg",
)

# 已知点播视频 CDN 主机（注意：不要误杀百度直播域名 p2.bdstatic.com）
_VOD_HOST_SUBSTRINGS = (
    "cloud.video.taobao.com",
    "vodcdn.video.taobao.com",
    "vd2.bdstatic.com",
    "vd3.bdstatic.com",
    "vd4.bdstatic.com",
    "vdse.bdstatic.com",
    "bizcommon.alicdn.com",
    "kwimgs.com",
    "antiserver.kuwo.cn",
    "mos-vod-drcn.dbankcdn.cn",
)

# 静态点播容器格式名（非直播）
_VOD_FORMAT_NAMES = {"mp4", "mov", "matroska", "webm", "avi", "asf", "ogg", "mp3", "wav"}

# 纯文本报错响应特征
_TEXT_ERROR_RE = re.compile(
    r"not available|access denied|forbidden|not found|unauthorized|expired|"
    r"blocked|invalid\s+(token|key|url|request)|geo[\s-]?block|region\s+restrict|"
    r"error\s*\d{3}|permission denied",
    re.IGNORECASE,
)

_FRAME_RE = re.compile(r"frame=\s*(\d+)")


def _detect_ipv6():
    """检测本机是否具备公网 IPv6 路由（无发包，毫秒级）"""
    try:
        s = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        try:
            s.connect(("2001:4860:4860::8888", 53))
            addr = s.getsockname()[0]
            return bool(addr) and not addr.startswith(("fe80:", "::1"))
        finally:
            s.close()
    except Exception:
        return False


def _host_key(url):
    try:
        p = urlparse(url)
        return p.netloc.lower() or url
    except Exception:
        return url


def _hostname(url):
    try:
        return (urlparse(url).hostname or "").lower()
    except Exception:
        return ""


def is_ipv6_url(url):
    return "://[" in url


def is_vod_url(url):
    """快速判断明显为点播/静态文件的 URL"""
    low = url.lower()
    try:
        parsed = urlparse(low)
    except Exception:
        return False
    host = parsed.hostname or ""
    path = parsed.path or ""
    query = parsed.query or ""

    if any(h in host for h in _VOD_HOST_SUBSTRINGS):
        return True
    if any(path.endswith(ext) for ext in _VOD_EXTENSIONS):
        return True
    if "format=mp4" in query:
        return True
    return False


def _parse_fps(rate_str):
    if not rate_str or rate_str in ("0/0", "N/A"):
        return 0.0
    try:
        if "/" in rate_str:
            num, den = rate_str.split("/", 1)
            den_f = float(den)
            fps = float(num) / den_f if den_f > 0 else 0.0
        else:
            fps = float(rate_str)
        return round(fps, 2) if 0 < fps <= 120 else 0.0
    except Exception:
        return 0.0


class IPTVSourceChecker:
    def __init__(self, config, state=None, round_no=0, max_sources_fn=None):
        self.config = config
        self.state = state if state is not None else {}
        self.round = round_no
        self.max_sources_fn = max_sources_fn
        self.ffmpeg = config.get("ffmpeg_bin", "ffmpeg")
        self.ffprobe = config.get("ffprobe_bin", "ffprobe")
        self.user_agent = config.get(
            "user_agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        )
        self.probe_timeout = float(config.get("probe_timeout", 3.5))
        self.check_timeout = float(config.get("check_timeout", 6.0))
        self.freeze_timeout = float(config.get("freeze_timeout", 18.0))
        self.freeze_duration = float(config.get("freeze_duration", 5.0))
        self.probe_workers = int(config.get("probe_workers", 32))
        self.ffprobe_workers = int(config.get("ffprobe_workers", 12))
        self.freeze_workers = int(config.get("freeze_workers", 4))
        self.per_host_probe = int(config.get("per_host_probe", 4))
        self.per_host_ffprobe = int(config.get("per_host_ffprobe", 2))
        self.per_host_freeze = int(config.get("per_host_freeze", 1))
        self.max_sources = int(config.get("max_sources_per_channel", 2))
        self.min_height = int(config.get("min_height", 480))
        self.max_gap = int(config.get("retest_backoff_max", 8))
        self.force_days = float(config.get("force_retest_days", 7))
        self.timeout_backoff_after = int(config.get("timeout_backoff_after", 2))
        self.excluded_sources = [s.lower() for s in config.get("excluded_sources", [])]

        skip_v6_cfg = config.get("skip_ipv6", "auto")
        if skip_v6_cfg == "auto":
            self.skip_ipv6 = not _detect_ipv6()
        else:
            self.skip_ipv6 = bool(skip_v6_cfg)
        if self.skip_ipv6:
            logger.info("本机无公网 IPv6 或已配置 skip_ipv6，将自动跳过 IPv6 源")

        self._session = requests.Session()
        adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64)
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)

        self._sem_lock = threading.Lock()
        self._host_sems = {}

    def _get_host_sem(self, stage, url, limit):
        key = (stage, _host_key(url))
        with self._sem_lock:
            sem = self._host_sems.get(key)
            if sem is None:
                sem = threading.BoundedSemaphore(limit)
                self._host_sems[key] = sem
            return sem

    # ---------------- 退避与稳定性状态 ----------------
    def _should_skip(self, url, now):
        st = self.state.get(url)
        if not st:
            return False
        if st.get("ok"):
            return False  # 上轮有效，本轮必复测
        reason = st.get("reason", "")
        fails = max(int(st.get("fails", 1)), 1)
        if reason == "timeout":
            if fails <= self.timeout_backoff_after:
                return False  # 偶发 1~2 次超时不降频，连续超时后退避
            gap = min(2 ** (fails - self.timeout_backoff_after), self.max_gap)
        else:
            gap = min(2 ** (fails - 1), self.max_gap)
        if self.round - int(st.get("round", 0)) >= gap:
            return False
        return (now - float(st.get("ts", 0))) < self.force_days * 86400

    def _prev_streak(self, url):
        st = self.state.get(url)
        if not st:
            return 0
        return int(st.get("streak", 1 if st.get("ok") else 0))

    def _remember(self, url, ok, reason, now):
        st = self.state.get(url, {})
        st["round"] = self.round
        st["ts"] = now
        if ok:
            st["ok"] = 1
            st["fails"] = 0
            st["reason"] = ""
            st["streak"] = int(st.get("streak", 0)) + 1
            st["ok_total"] = int(st.get("ok_total", 0)) + 1
        else:
            st["ok"] = 0
            st["fails"] = int(st.get("fails", 0)) + 1
            st["reason"] = reason
            st["streak"] = 0
        self.state[url] = st

    # ---------------- 第一段：HTTP 预检 ----------------
    def _fetch(self, url, headers=None):
        """取响应前 8KB，返回 (ok, raw_bytes, content_type, reason)"""
        try:
            h = {"User-Agent": self.user_agent, "Accept": "*/*"}
            if headers:
                h.update(headers)
            with self._session.get(
                url,
                stream=True,
                timeout=(self.probe_timeout, self.probe_timeout),
                headers=h,
                allow_redirects=True,
            ) as r:
                if r.status_code not in (200, 206):
                    return False, b"", "", f"http_{r.status_code}"
                ctype = (r.headers.get("Content-Type") or "").lower()
                head = bytearray()
                for chunk in r.iter_content(2048):
                    if not chunk:
                        break
                    head.extend(chunk)
                    if len(head) >= 8192:
                        break
                return True, bytes(head), ctype, ""
        except requests.Timeout:
            return False, b"", "", "timeout"
        except Exception:
            return False, b"", "", "probe_error"

    def _probe_segment(self, base, text):
        """可选 HLS 分片深层预检（默认关闭）"""
        lines = [l.strip() for l in text.splitlines() if l.strip()]
        if "#EXT-X-ENDLIST" in text:
            return False, "vod_endlist"
        if "#EXT-X-STREAM-INF" in text:
            best_bw, best_uri = -1, None
            for i, l in enumerate(lines):
                if not l.startswith("#EXT-X-STREAM-INF"):
                    continue
                m = re.search(r"BANDWIDTH=(\d+)", l)
                bw = int(m.group(1)) if m else 0
                for nxt in lines[i + 1:]:
                    if not nxt.startswith("#"):
                        if bw > best_bw:
                            best_bw, best_uri = bw, nxt
                        break
            if not best_uri:
                return False, "no_variant"
            ok, raw, _, reason = self._fetch(urljoin(base, best_uri))
            if not ok:
                if reason in ("http_404", "http_403", "http_410"):
                    return False, f"variant_{reason}"
                return True, ""
            text = raw.decode("utf-8", "ignore")
            if "#EXT-X-ENDLIST" in text:
                return False, "vod_endlist"
            lines = [l.strip() for l in text.splitlines() if l.strip()]

        seg = next((l for l in lines if not l.startswith("#")), None)
        if not seg:
            return False, "no_segment"
        try:
            with self._session.get(
                urljoin(base, seg),
                stream=True,
                timeout=(self.probe_timeout, self.probe_timeout),
                headers={"User-Agent": self.user_agent, "Range": "bytes=0-4095"},
                allow_redirects=True,
            ) as r:
                if r.status_code in (404, 403, 410):
                    return False, f"seg_http_{r.status_code}"
                data = next(r.iter_content(2048), b"")
                if not data:
                    return False, "seg_empty"
                if data[:1] == b"\x47" or data[:3] in (b"FLV", b"ID3"):
                    return True, ""
                if b"ftyp" in data[:64] or b"moof" in data[:64] or data[:1] == b"\xff":
                    return True, ""
                if data.lstrip()[:1] == b"<":
                    return False, "seg_html"
                return True, ""
        except Exception:
            return True, ""

    def _probe(self, url):
        """第一段：HTTP 预检（按 host 限并发）"""
        if not url.startswith(("http://", "https://")):
            return True, "", ""  # rtmp/rtsp 直接交给 ffprobe

        sem = self._get_host_sem("probe", url, self.per_host_probe)
        with sem:
            ok, raw, ctype, reason = self._fetch(url)
        if not ok:
            return False, "", reason
        if not raw:
            return False, "", "empty_body"

        # 1. 明确的非视频 MIME
        if "text/html" in ctype:
            return False, "", "html_page"
        if ctype.startswith(("image/", "audio/")):
            return False, "", "non_video_mime"

        # 2. 二进制裸流快速放行（MPEG-TS / HTTP-FLV / udpxy RTP-over-HTTP）
        if raw[:1] == b"\x47" or (len(raw) > 188 and raw[188:189] == b"\x47") or raw[:3] == b"FLV":
            return True, "", ""

        text = raw.decode("utf-8", "ignore")
        low = text.lstrip().lower()

        # 3. HTML / XML 报错页拦截（放行 DASH MPD）
        if low.startswith(("<!doctype", "<html", "<head", "<body")):
            return False, "", "html_page"
        if low.startswith("<?xml") and "<mpd" not in low:
            return False, "", "xml_page"

        # 4. HLS 播放列表：无论 deep_precheck 是否开启，一律剔除 #EXT-X-ENDLIST（点播）
        if "#extm3u" in low or "#ext-x-" in low:
            if "#ext-x-endlist" in low:
                return False, "", "vod_endlist"
            # 旧直播录像（m3u8 带过期 PROGRAM-DATE-TIME）
            m = re.search(r"#EXT-X-PROGRAM-DATE-TIME:(\S+)", text)
            if m:
                pdt = _parse_pdt(m.group(1))
                if pdt is not None and time.time() - pdt > self.config.get("stale_live_max_age", 86400):
                    return False, "", "stale_live_pdt"
            if self.config.get("deep_precheck", False):
                ok_seg, seg_reason = self._probe_segment(url, text)
                if not ok_seg:
                    return False, "", seg_reason
            return True, text, ""

        # 5. 短纯文本报错（如 "this content is not available in your area,thanks." / JSON 报错）
        if len(raw) < 1024:
            if _TEXT_ERROR_RE.search(text):
                return False, "", "text_error"
            if low.startswith(("{", "[")) and ("error" in low or "code" in low or "msg" in low):
                return False, "", "json_error"
            # 纯 ASCII 可打印短文本且既不是 M3U 也不是二进制流
            printable = sum(1 for b in raw if 9 <= b <= 13 or 32 <= b <= 126)
            if len(raw) < 256 and printable / len(raw) > 0.92:
                return False, "", "text_error"

        return True, text, ""

    @staticmethod
    def _quality_from_playlist(text):
        if not text or "#EXT-X-STREAM-INF" not in text:
            return {}
        best = {"height": 0, "bitrate": 0}
        for line in text.splitlines():
            if not line.startswith("#EXT-X-STREAM-INF"):
                continue
            bw = re.search(r"BANDWIDTH=(\d+)", line)
            rs = re.search(r"RESOLUTION=(\d+)x(\d+)", line)
            h = int(rs.group(2)) if rs else 0
            b = int(bw.group(1)) if bw else 0
            if (h, b) > (best["height"], best["bitrate"]):
                best = {"height": h, "bitrate": b}
        return best

    # ---------------- 第二段：ffprobe ----------------
    def _ffprobe(self, url, playlist_quality):
        """第二段：ffprobe 探测流信息、分辨率、码率、音轨与点播容器；超时或偶发失败重试一次"""
        cmd = [
            self.ffprobe, "-v", "quiet",
            "-print_format", "json",
            "-show_streams", "-show_format",
            "-analyzeduration", "2000000",
            "-probesize", "2000000",
        ]
        if url.startswith(("http://", "https://")):
            cmd += ["-user_agent", self.user_agent]
        cmd += ["-i", url]

        last_reason = "timeout"
        sem = self._get_host_sem("ffprobe", url, self.per_host_ffprobe)

        for attempt in (0, 1):
            timeout = self.check_timeout * (1.5 if attempt else 1.0)
            try:
                with sem:
                    start = time.time()
                    r = subprocess.run(cmd, capture_output=True, timeout=timeout)
                    latency = time.time() - start

                if r.returncode != 0:
                    last_reason = "ffprobe_fail"
                    if attempt == 0:
                        time.sleep(0.3)
                        continue
                    return False, float("inf"), {}, last_reason

                info = json.loads(r.stdout.decode("utf-8", "ignore") or "{}")
                streams = info.get("streams", [])
                fmt = info.get("format", {}) or {}

                video_streams = [s for s in streams if s.get("codec_type") == "video"]
                if not video_streams:
                    return False, float("inf"), {}, "no_video"

                # 检测点播容器（MP4/MKV/MOV 等）与超长有限时长 HLS 点播
                fmt_names = {x.strip().lower() for x in (fmt.get("format_name") or "").split(",") if x.strip()}
                is_live_fmt = bool(fmt_names & {"hls", "mpegts", "flv", "rtsp", "rtp", "dash"})
                if (fmt_names & _VOD_FORMAT_NAMES) and not is_live_fmt:
                    return False, float("inf"), {}, "vod_container"
                try:
                    dur = float(fmt.get("duration") or 0)
                except (TypeError, ValueError):
                    dur = 0.0
                if dur > 600:
                    return False, float("inf"), {}, "vod_duration"

                h = w = br = 0
                fps = 0.0
                for s in video_streams:
                    sh = int(s.get("height") or 0)
                    sw = int(s.get("width") or 0)
                    if sh > h:
                        h = sh
                        w = sw
                        fps = _parse_fps(s.get("avg_frame_rate") or s.get("r_frame_rate"))
                    try:
                        br = max(br, int(s.get("bit_rate") or 0))
                    except (TypeError, ValueError):
                        pass

                # 补充 format 级码率与 master playlist 码率/分辨率
                try:
                    br = max(br, int(fmt.get("bit_rate") or 0))
                except (TypeError, ValueError):
                    pass
                if playlist_quality:
                    if h == 0:
                        h = int(playlist_quality.get("height") or 0)
                    br = max(br, int(playlist_quality.get("bitrate") or 0))

                if self.min_height > 0 and 0 < h < self.min_height:
                    return False, float("inf"), {}, f"low_res_{h}p"

                has_audio = any(s.get("codec_type") == "audio" for s in streams)
                quality = {
                    "height": h,
                    "width": w,
                    "bitrate": br,
                    "has_audio": has_audio,
                    "fps": fps,
                    "streak": self._prev_streak(url) + 1,
                }
                return True, latency, quality, ""

            except subprocess.TimeoutExpired:
                last_reason = "timeout"
                if attempt == 0:
                    continue
                return False, float("inf"), {}, "timeout"
            except Exception:
                return False, float("inf"), {}, "ffprobe_error"

        return False, float("inf"), {}, last_reason

    # ---------------- 第三段：实播解帧 + 静态画面检测 ----------------
    def _verify_live_decode(self, url):
        """真正解码数秒画面：验证不报错、不超时卡死、有持续帧、非静态死图。
        返回 (ok, reason)
        """
        cmd = [self.ffmpeg, "-hide_banner", "-loglevel", "info"]
        if url.startswith(("http://", "https://")):
            cmd += ["-user_agent", self.user_agent]
        cmd += [
            "-i", url,
            "-t", str(self.freeze_duration),
            "-vf", "freezedetect=n=0.001:d=3.5",
            "-an", "-f", "null", "-",
        ]
        sem = self._get_host_sem("freeze", url, self.per_host_freeze)
        try:
            with sem:
                r = subprocess.run(cmd, capture_output=True, timeout=self.freeze_timeout, text=True)
            stderr = r.stderr or ""
            if r.returncode != 0:
                return False, "decode_error"
            if "freeze_start" in stderr:
                return False, "static"
            frames = _FRAME_RE.findall(stderr)
            decoded = int(frames[-1]) if frames else 0
            if decoded < 10:
                return False, "low_fps"
            return True, ""
        except subprocess.TimeoutExpired:
            return False, "freeze_timeout"
        except Exception:
            return False, "decode_error"

    def _rank_key(self, item):
        """与 main.py 一致的候选排序键：延迟达标 > 有音轨 > 分辨率档位 > 历史稳定 > 码率 > 延迟"""
        lat = item["latency"]
        q = item.get("quality") or {}
        thr = float(self.config.get("latency_threshold", 3.0))
        h = int(q.get("height", 0))
        if h >= 2160:
            res_tier = 0
        elif h >= 1080:
            res_tier = 1
        elif h >= 720:
            res_tier = 2
        elif h >= 540:
            res_tier = 3
        elif h > 0:
            res_tier = 4
        else:
            res_tier = 5
        has_audio = 0 if q.get("has_audio", True) else 1
        streak_bonus = 0 if int(q.get("streak", 0)) >= 2 else 1
        return (
            0 if lat <= thr else 1,
            has_audio,
            res_tier,
            -h,
            streak_bonus,
            -int(q.get("bitrate", 0)),
            lat,
        )

    def check(self, channels):
        now = time.time()
        all_tasks = []
        unique_urls = set()
        skipped_backoff = 0
        skipped_ipv6 = 0
        skipped_vod = 0
        skipped_excluded = 0

        # 预先按频道过滤并收集待测唯一 URL
        url_pre_reject = {}  # url -> reason
        channel_urls_to_test = {}  # cid -> (info, [url, ...])

        for channel_id, (info, urls) in channels.items():
            kept = []
            for url in urls:
                if self.skip_ipv6 and is_ipv6_url(url):
                    skipped_ipv6 += 1
                    continue
                low_url = url.lower()
                if any(ex in low_url for ex in self.excluded_sources):
                    skipped_excluded += 1
                    url_pre_reject[url] = "excluded"
                    continue
                if is_vod_url(url):
                    skipped_vod += 1
                    url_pre_reject[url] = "vod_url"
                    continue
                if self._should_skip(url, now):
                    skipped_backoff += 1
                    continue
                kept.append(url)
                unique_urls.add(url)
            if kept:
                channel_urls_to_test[channel_id] = (info, kept)
                all_tasks.extend((channel_id, url) for url in kept)

        total_raw = sum(len(u) for _, u in channels.values())
        logger.info(
            f"共 {total_raw} 条源引用 -> 唯一待测 {len(unique_urls)} 个 "
            f"(跳过: IPv6={skipped_ipv6}, 点播={skipped_vod}, 黑名单={skipped_excluded}, 退避={skipped_backoff})"
        )

        probe_list = list(unique_urls)
        random.shuffle(probe_list)

        valid = {}           # url -> (ok, latency, quality, reason)
        playlist_q = {}      # url -> playlist quality dict

        # --- 第一段：HTTP 预检 ---
        def do_probe(url):
            ok, text, reason = self._probe(url)
            return url, ok, text, reason

        with ThreadPoolExecutor(max_workers=self.probe_workers) as ex:
            for url, ok, text, reason in tqdm(
                ex.map(do_probe, probe_list), total=len(probe_list), desc="预检"
            ):
                if not ok:
                    valid[url] = (False, float("inf"), {}, reason)
                else:
                    playlist_q[url] = self._quality_from_playlist(text)

        # --- 第二段：ffprobe（打乱顺序 + 按 host 限并发）---
        stage2 = list(playlist_q.keys())
        random.shuffle(stage2)
        logger.info(f"预检通过 {len(stage2)}/{len(probe_list)} 个，进入 ffprobe 探测")

        def do_ffprobe(url):
            ok, lat, q, reason = self._ffprobe(url, playlist_q[url])
            return url, ok, lat, q, reason

        with ThreadPoolExecutor(max_workers=self.ffprobe_workers) as ex:
            for url, ok, lat, q, reason in tqdm(
                ex.map(do_ffprobe, stage2), total=len(stage2), desc="探测"
            ):
                valid[url] = (ok, lat, q, reason)

        stage2_ok = sum(1 for v in valid.values() if v[0])
        logger.info(f"ffprobe 通过 {stage2_ok}/{len(stage2)} 个，进入实播解帧与静态检测")

        # --- 第三段：按频道迭代验证，直到每个频道凑齐 max_sources 个不同 host 的真活流 ---
        cand = {}
        for channel_id, (info, urls) in channel_urls_to_test.items():
            items = []
            for url in urls:
                ok, lat, q, _ = valid.get(url, (False, float("inf"), {}, "skipped"))
                if ok:
                    items.append({"url": url, "latency": lat, "quality": q})
            if items:
                items.sort(key=self._rank_key)
                cand[channel_id] = items

        verified_urls = {}  # url -> (ok, reason)
        max_rounds = 4

        for r_idx in range(max_rounds):
            batch = []
            batch_set = set()
            for channel_id, items in cand.items():
                good_hosts = set()
                for it in items:
                    u = it["url"]
                    if u in verified_urls and verified_urls[u][0]:
                        good_hosts.add(_hostname(u) or u)
                ch_info = channel_urls_to_test[channel_id][0]
                target_sources = (
                    int(self.max_sources_fn(ch_info))
                    if self.max_sources_fn is not None
                    else self.max_sources
                )
                need = target_sources - len(good_hosts)
                if need <= 0:
                    continue
                picked_hosts = set(good_hosts)
                for it in items:
                    u = it["url"]
                    if u in verified_urls:
                        continue
                    h = _hostname(u) or u
                    if h in picked_hosts:
                        continue
                    picked_hosts.add(h)
                    if u not in batch_set:
                        batch_set.add(u)
                        batch.append(u)
                    need -= 1
                    if need <= 0:
                        break

            if not batch:
                break

            random.shuffle(batch)
            desc = f"实播检测#{r_idx + 1}" if r_idx > 0 else "实播检测"

            def do_verify(u):
                ok, reason = self._verify_live_decode(u)
                return u, ok, reason

            with ThreadPoolExecutor(max_workers=self.freeze_workers) as ex:
                for u, ok, reason in tqdm(ex.map(do_verify, batch), total=len(batch), desc=desc):
                    verified_urls[u] = (ok, reason)
                    if not ok:
                        valid[u] = (False, float("inf"), {}, reason)

        # 未进入实播验证的 Stage2 候补不标为最终有效（但也不当作失败污染退避状态）
        # 只记录真正测出结果的 URL 到 state.json
        for url in unique_urls:
            ok, lat, q, reason = valid.get(url, (False, float("inf"), {}, "skipped"))
            if ok and url in verified_urls:
                self._remember(url, True, "", now)
            elif not ok:
                self._remember(url, False, reason, now)
            # 若 ok 但因同频道已有更优源而未做 Stage3，保持上轮状态不变（不误杀也不虚增 streak）

        # 汇总每个频道的最终结果（只把通过 Stage3 实播验证的标为 valid=True）
        results = {}
        for channel_id, (info, urls) in channel_urls_to_test.items():
            src_list = []
            for url in urls:
                ok, lat, q, _ = valid.get(url, (False, float("inf"), {}, "skipped"))
                final_ok = bool(ok and verified_urls.get(url, (False, ""))[0])
                src_list.append((url, final_ok, lat if final_ok else float("inf"), q if final_ok else {}))
            results[channel_id] = {"info": info, "sources": src_list}

        n_verified_ok = sum(1 for ok, _ in verified_urls.values() if ok)
        n_valid_ch = sum(1 for r in results.values() if any(x[1] for x in r["sources"]))
        logger.info(
            f"检测完成：实播通过 {n_verified_ok}/{len(verified_urls)} 个唯一源，"
            f"有效频道 {n_valid_ch} 个（唯一待测 {len(unique_urls)} 个）"
        )
        return results
