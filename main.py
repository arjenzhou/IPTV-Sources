#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import gzip
import hashlib
import json
import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from logging.handlers import RotatingFileHandler
from urllib.parse import urlparse

import requests

from checker import IPTVSourceChecker
from collector import IPTVSourceCollector, clean_stream_urls
from epg_builder import build_epg_for_channels

# 配置日志（轮转：单文件 10MB，保留 3 份）
_log_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "iptv_update.log")
_fmt = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
_file_handler = RotatingFileHandler(_log_path, maxBytes=10 * 1024 * 1024, backupCount=3, encoding="utf-8")
_file_handler.setFormatter(_fmt)
_stream_handler = logging.StreamHandler()
_stream_handler.setFormatter(_fmt)
logging.basicConfig(level=logging.INFO, handlers=[_file_handler, _stream_handler])
logger = logging.getLogger("IPTV-Main")


# ---------------- 垃圾条目与清洗规则 ----------------
_JUNK_TITLE_RE = re.compile(
    r"(?:^\d{4}[-/.年]\d{1,2}[-/.月]\d{1,2}|"
    r"^\d{8}[\s_]\d{2}:\d{2}|"
    r"^(?:unknown\s*channel|未知频道|未知|null|none|test)$|"
    r"更新时间|关于本源|请勿贩卖|免责声明|公众号|微信群|测试视频|测试台|"
    r"点击更新|订阅地址|历年春晚|春晚\d{4}|^春晚)",
    re.IGNORECASE,
)

_JUNK_GROUP_RE = re.compile(
    r"更新时间|🕘|公告|免责|声明|说明|历年春晚|测试",
    re.IGNORECASE,
)

_MOJIBAKE_RE = re.compile(r"é¢|è§|æ\x9c|ç\x94|å\x8f|â\x80|ï¼|ã\x80")

# 标题中常见的清晰度/线路噪声标记（归一化前剥离）
_TAG_NOISE_RE = re.compile(
    r"(?:\[(?:[^\]]*(?:高清|超清|标清|蓝光|流畅|HDR|HD|FHD|UHD|SD|Not\s*24/7|Geo-blocked|IPV[46]|移动|电信|联通|备用|线路)[^\]]*)\]|"
    r"\((?:\d{3,4}[pi]|4K|8K|HD|FHD|UHD|SD|高清|超清|标清|国|粤|台|英|中|备|主|Not\s*24/7|Geo-blocked)\)|"
    r"「(?:移动|电信|联通|高清|超清|中|港|台|备)」|"
    r"【(?:高清|超清|标清|蓝光|移动|电信|联通|备|主)】)",
    re.IGNORECASE,
)

_TRAILING_QUAL_RE = re.compile(
    r"(?:[\s\-_]+(?:FHD|UHD|HD|SD|4K|8K|2160P|1080P|720P|576P|480P|超清HDR|超清|高清|标清|蓝光|测试)|"
    r"(?<=[\u4e00-\u9fff])(?:超清HDR|超清|高清|标清|蓝光|FHD|UHD|HD|SD|4K|8K)|"
    r"(?<=[0-9])(?:超清HDR|超清|高清|标清|蓝光|FHD|UHD|HD|SD))$",
    re.IGNORECASE,
)

_FULLWIDTH_TRANS = str.maketrans(
    "０１２３４５６７８９ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺ"
    "ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ－＋（）　",
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "abcdefghijklmnopqrstuvwxyz-+() ",
)

_NULL_ATTRS = {"", "null", "none", "n/a", "undefined"}

_EPG_TRANSIENT_ERRORS = (
    requests.exceptions.SSLError,
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
)

# 仅保留中文/英文：允许的 tvg-id 国家码
_ALLOWED_TVG_COUNTRIES = {
    "cn", "hk", "mo", "tw", "sg",
    "us", "uk", "gb", "ca", "au", "nz", "ie", "za",
}

# 非中英文脚本字符（西里尔、阿拉伯/波斯、日文假名、韩文谚文、泰文、印度系、希伯来、希腊）
_NON_ZH_EN_SCRIPT_RE = re.compile(
    r"[\u0400-\u04FF\u0600-\u06FF\u0750-\u077F\u3040-\u30FF\uAC00-\uD7AF\u1100-\u11FF"
    r"\u0E00-\u0E7F\u0900-\u0D7F\u0590-\u05FF\u0370-\u03FF]"
)

# 标题/分组中的小语种中文标识
_NON_ZH_EN_ZH_LABEL_RE = re.compile(
    r"法语|法文|西语|西班牙语|俄语|俄文|阿语|阿拉伯语|德语|德文|"
    r"日语|日文|韩语|韩文|朝鲜语|朝语|波斯语|意语|意大利语|葡语|葡萄牙语|"
    r"泰语|越语|越南语|印地语|土耳其语|波兰语|捷克语|匈牙利语|罗马尼亚语|"
    r"保加利亚语|乌克兰语|半岛新闻",
    re.IGNORECASE,
)

# 标题/分组/tvg-id 中的非中英地区或小语种频道标识
_NON_ZH_EN_LATIN_RE = re.compile(
    r"czechia|czech\s*republic|hungary|romania|slovakia|bulgaria|poland|polsat|"
    r"germany|deutsch|rossiya|russia|russian|latin\s*america|argentina|bolivia|"
    r"chile|mexico|peru|colombia|brazil|brasil|syria|arabic|persian|iran|farsi|"
    r"japan|korea|korean|français|francais|french|español|espanol|spanish|"
    r"italiano|italian|turkish|türk|ukraine|serbia|croatia|slovenia|dutch|nederland|"
    r"sweden|norway|denmark|finland|portugal|greece|israel|morocco|egypt|algeria|"
    r"panregional|pamana|kanal\s*jadid|canaf54|arryadia|claro\s*sports|ovacion|"
    r"entel\s*gol|tigo\s*sports|spiler|dvojka|spektrum|ct\s*sport|\bct2\b|m4\s*sport|"
    r"digi\s*sport|prima\s*sport|sos\s*kanal|eurochannel|a\s*spor\b|deporte|calcio",
    re.IGNORECASE,
)

_NON_ZH_EN_REGION_AT_RE = re.compile(
    r"@(?:czechia|hungary|germany|rossiya|russia|south|panregional|argentina|"
    r"pamana|poland|romania|slovakia|bulgaria|france|spain|italy|brazil|mexico|"
    r"arabic|persian|latin|czech|slovak|hungarian|romanian|polish)",
    re.IGNORECASE,
)

_NON_ZH_EN_GROUP_RE = re.compile(r"日韩|日本|韩国|korea|japan", re.IGNORECASE)

_ENGLISH_INTL_ALLOW_RE = re.compile(r"\b(?:fightbox|docubox)\b", re.IGNORECASE)

_DROP_CHANNEL_RE = re.compile(
    r"supreme\s*master|church|bible|jesus|christ|muslim|islam|prayer|worship|"
    r"good\s*tv|god\s*tv|\bewtn\b|\btbn\b|daystar|hope\s*channel|3abn|"
    r"宗教|佛教|唯心|大爱|大愛|好消息|人间卫视|人間衛視|beautiful\s*life|"
    r"购物|購物|好易购|易购|家有购物|优购物|央广购物|快乐购|风尚购物|欢腾购物|东方购物|家家购物|时尚购物|"
    r"home\s*shopping|teleshopping|teleshop|shopping|\bqvc\b|\bhsn\b|\bshop\b|"
    r"^大立(?:电视|台)?$|\bdali\s*tv\b|"
    r"^cetv[-\s]?[24]$|^中国教育(?:电视台)?[24]台?$|"
    r"^山东教育卫视$|^安多卫视$|^ando\s*tv$|^延边卫视$|"
    r"^解说_|^新闻综合$|^延边[-\s_]?2$",
    re.IGNORECASE,
)

_DROP_GROUP_RE = re.compile(r"religious|shop|legislative|购物|宗教", re.IGNORECASE)


def _country_from_tvg_id(tvg_id):
    if not tvg_id:
        return ""
    m = re.search(r"\.([a-z]{2})(?:@|$)", tvg_id.lower())
    return m.group(1) if m else ""


def is_drop_channel(title, group=""):
    """过滤宗教、购物、议会等低价值频道"""
    t = (title or "").strip()
    g = (group or "").strip()
    if g and _DROP_GROUP_RE.search(g):
        return True
    if t and _DROP_CHANNEL_RE.search(t):
        return True
    return False


def is_non_zh_en_channel(title, group="", tvg_id=""):
    """仅保留中文和英文频道，从源头过滤日韩、中东欧、德法西俄阿波斯等小语种频道"""
    t = (title or "").strip()
    g = (group or "").strip()
    tid = (tvg_id or "").strip()

    if not t:
        return True
    if _NON_ZH_EN_SCRIPT_RE.search(t) or (g and _NON_ZH_EN_SCRIPT_RE.search(g)):
        return True
    if _NON_ZH_EN_ZH_LABEL_RE.search(t):
        return True
    if g and _NON_ZH_EN_GROUP_RE.search(g):
        return True
    if _NON_ZH_EN_LATIN_RE.search(t) or (tid and _NON_ZH_EN_REGION_AT_RE.search(tid)):
        return True

    cc = _country_from_tvg_id(tid)
    if cc and cc not in _ALLOWED_TVG_COUNTRIES:
        # 显式标明 English（如 Real Madrid TV English）或公认英文国际台（FightBox/DocuBox）允许通过
        if re.search(r"\benglish\b", t, re.IGNORECASE) or _ENGLISH_INTL_ALLOW_RE.search(t):
            return False
        return True

    return False


def load_config():
    """加载配置文件"""
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json")
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            config = json.load(f)
        logger.info(f"成功从 {config_path} 加载配置")
        return config
    except Exception as e:
        logger.error(f"加载配置文件失败: {e}")
        sys.exit(1)


def is_junk_channel(title, group=""):
    """过滤非直播频道（更新时间横幅、免责声明、春晚点播、乱码分组等）"""
    t = (title or "").strip()
    g = (group or "").strip()
    if not t:
        return True
    if _JUNK_TITLE_RE.search(t):
        return True
    if g and (_JUNK_GROUP_RE.search(g) or _MOJIBAKE_RE.search(g)):
        return True
    if _MOJIBAKE_RE.search(t):
        return True
    return False


def _compile_name_map(config):
    """预编译 config['channel_name_map'] 正则，提高性能"""
    compiled = []
    for pattern, target in (config.get("channel_name_map") or {}).items():
        try:
            compiled.append((re.compile(pattern, re.IGNORECASE), target))
        except re.error as e:
            logger.warning(f"无效的 channel_name_map 正则 {pattern!r}: {e}")
    return compiled


_LEADING_QUAL_RE = re.compile(
    r"^(?:4K|8K|2160P|1080P|720P|FHD|UHD|HD|SD|超清|高清|标清)(?:[\s\-_]+|(?=[\u4e00-\u9fff]))",
    re.IGNORECASE,
)

def clean_channel_title(name):
    """清理频道名里的全角字符、清晰度/线路噪声前后缀及冗余“频道”尾缀"""
    if not name:
        return ""
    s = name.translate(_FULLWIDTH_TRANS).strip()
    # 多次剥离嵌套标签和前后缀清晰度词（保护 CCTV-4K / CCTV-8K）
    for _ in range(3):
        prev = s
        s = _TAG_NOISE_RE.sub("", s).strip()
        if not re.match(r"^cctv[-\s]?[48]k", s, re.IGNORECASE):
            s = _LEADING_QUAL_RE.sub("", s).strip()
        if not re.search(r"cctv[-\s]?[48]k$", s, re.IGNORECASE):
            s = _TRAILING_QUAL_RE.sub("", s).strip()
        if s == prev:
            break
    # 合并“XX电视台YY频道”与“XXYY”/“XXYY频道”类地方台重复名
    s = re.sub(r"电视台(?=[一-鿿]{2,})", "", s)
    # 去掉长中文频道名末尾冗余“频道”（保留短通用名如“新闻频道”“体育频道”“梨园频道”不误砍，但合并≥4字前缀如“广东珠江频道”->“广东珠江”、“优漫卡通频道”->“优漫卡通”、“南京新闻综合频道”->“南京新闻综合”）
    if re.search(r"[一-鿿A-Za-z0-9]{4,}频道$", s) and not re.search(r"^(?:体育休闲|新闻综合|公共新闻|影视娱乐|少儿科教)频道$", s):
        s = s[:-2]
    s = re.sub(r"\s+", " ", s).strip(" -_|·•")
    return s


def normalize_channel_name(name, config, compiled_map=None):
    """规范化频道名称（不依赖 EPG，始终运行）"""
    cleaned = clean_channel_title(name)
    if not cleaned:
        return (name or "").strip()

    rules = compiled_map if compiled_map is not None else _compile_name_map(config)
    for regex, normalized_name in rules:
        if regex.search(cleaned):
            return normalized_name
    # 兜底清理轮播频道残留的“电影_”前缀
    if cleaned.startswith("电影_") and len(cleaned) > 3:
        return cleaned[3:].strip()
    return cleaned


def parse_extinf(extinf_line):
    """解析 EXTINF 行，提取并清洗频道属性（按引号外逗号拆分，避免 User-Agent 含逗号截断标题）"""
    info = {}
    try:
        in_quote = False
        comma_idx = -1
        for idx, ch in enumerate(extinf_line):
            if ch == '"':
                in_quote = not in_quote
            elif ch == "," and not in_quote:
                comma_idx = idx
                break
        if comma_idx >= 0:
            attrs_part = extinf_line[:comma_idx]
            info["title"] = extinf_line[comma_idx + 1:].strip()
        else:
            attrs_part = extinf_line

        for key, value in re.findall(r'(\w+[-\w]*)\s*=\s*"([^"]*)"', attrs_part):
            val = value.strip()
            if val.lower() in _NULL_ATTRS:
                continue
            info[key] = val
    except Exception as e:
        logger.error(f"解析 EXTINF 失败: {e}")
    return info


def _logo_score(logo_url):
    """台标优先级评分（优先保留 HTTPS 且稳定图床的台标）"""
    if not logo_url or not logo_url.startswith(("http://", "https://")):
        return 0
    low = logo_url.lower()
    if "live.fanmingming.cn" in low:
        return 5
    if "tb.zbds.top" in low or "fanmingming.com" in low:
        return 4
    if low.startswith("https://"):
        return 3
    return 2


def _merge_channel_info(existing, incoming, norm_title):
    """合并同一规范频道的元数据：择优保留台标、有效 tvg-id 和有意义的分组"""
    merged = dict(existing)
    merged["title"] = norm_title
    merged["tvg-name"] = norm_title

    # 择优保留台标
    if _logo_score(incoming.get("tvg-logo", "")) > _logo_score(merged.get("tvg-logo", "")):
        merged["tvg-logo"] = incoming["tvg-logo"]

    # 择优保留非纯数字的 tvg-id
    inc_id = incoming.get("tvg-id", "")
    cur_id = merged.get("tvg-id", "")
    if (not cur_id or cur_id.isdigit()) and inc_id and not inc_id.isdigit():
        merged["tvg-id"] = inc_id
    elif cur_id and cur_id.isdigit():
        merged.pop("tvg-id", None)

    # 择优保留更具体的 group-title
    if not merged.get("group-title") and incoming.get("group-title"):
        merged["group-title"] = incoming["group-title"]

    # 保留 http-referrer（如官方源需要）
    if not merged.get("http-referrer") and incoming.get("http-referrer"):
        merged["http-referrer"] = incoming["http-referrer"]

    return merged


def parse_m3u_file(filepath, config=None, compiled_map=None):
    """解析单个 M3U 文件，清洗 URL、过滤垃圾条目并按规范化频道名聚合"""
    logger.info(f"解析 M3U 文件: {filepath}")
    try:
        with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
            content = f.read().lstrip("\ufeff")
    except Exception as e:
        logger.error(f"读取文件失败: {filepath}, 错误: {e}")
        return {}

    channels = {}
    lines = content.strip().splitlines()
    if not lines or not lines[0].lstrip().startswith("#EXTM3U"):
        logger.warning(f"不是有效的 M3U 文件: {filepath}")
        return channels

    excluded = [s.lower() for s in (config or {}).get("excluded_sources", [])]
    i = 1
    while i < len(lines):
        line = lines[i].strip()
        if not line.startswith("#EXTINF"):
            i += 1
            continue

        info = parse_extinf(line)
        raw_title = info.get("title") or info.get("tvg-name") or ""
        raw_group = info.get("group-title", "")

        # 查找紧随其后的 URL 行（跳过注释行如 #EXTVLCOPT）
        url_line = None
        j = i + 1
        while j < len(lines):
            nxt = lines[j].strip()
            if nxt.startswith("#EXTINF"):
                break
            if nxt and not nxt.startswith("#"):
                url_line = nxt
                break
            j += 1

        if not url_line:
            i = j
            continue

        i = j + 1

        raw_tvg_id = info.get("tvg-id", "")
        if (
            is_junk_channel(raw_title, raw_group)
            or is_drop_channel(raw_title, raw_group)
            or is_non_zh_en_channel(raw_title, raw_group, raw_tvg_id)
        ):
            continue

        urls = [
            u for u in clean_stream_urls(url_line)
            if not any(ex in u.lower() for ex in excluded)
        ]
        if not urls:
            continue

        norm_title = normalize_channel_name(raw_title, config or {}, compiled_map)
        if (
            not norm_title
            or is_junk_channel(norm_title, raw_group)
            or is_drop_channel(norm_title, raw_group)
            or is_non_zh_en_channel(norm_title, raw_group, raw_tvg_id)
        ):
            continue

        # 去掉纯数字 tvg-id（防止无意义数字污染）
        if info.get("tvg-id", "").isdigit():
            info.pop("tvg-id", None)

        key = norm_title.lower() if norm_title.isascii() else norm_title
        if key in channels:
            channels[key][0] = _merge_channel_info(channels[key][0], info, norm_title)
            existing_set = set(channels[key][1])
            for u in urls:
                if u not in existing_set:
                    channels[key][1].append(u)
                    existing_set.add(u)
        else:
            info["title"] = norm_title
            info["tvg-name"] = norm_title
            channels[key] = [info, urls]

    logger.info(f"从文件 {os.path.basename(filepath)} 解析出 {len(channels)} 个有效频道")
    return channels


def _epg_cache_filename(epg_url):
    parsed = urlparse(epg_url)
    base = os.path.basename(parsed.path.strip("/")) or "epg.xml"
    digest = hashlib.md5(epg_url.encode("utf-8")).hexdigest()[:10]
    host_parts = parsed.netloc.split(".")
    domain = host_parts[-2] if len(host_parts) > 1 else parsed.netloc
    domain = domain.replace(":", "_").replace("-", "_").replace(".", "_")
    return re.sub(r"[^\w.-]", "_", f"{domain}_{digest}_{base}")


def _parse_epg_xml_bytes(raw_bytes, epg_url):
    """解析 EPG XML 字节流（按 gzip 魔数自动解压），返回 {cid: {id, name, names, icon}}"""
    content = gzip.decompress(raw_bytes) if raw_bytes[:2] == b"\x1f\x8b" else raw_bytes
    root = ET.fromstring(content)
    parsed = {}
    for channel in root.findall(".//channel"):
        cid = (channel.get("id") or "").strip()
        if not cid:
            continue
        names = []
        for dn in channel.findall("display-name"):
            if dn.text and dn.text.strip():
                names.append(dn.text.strip())
        name = names[0] if names else cid
        icon = channel.find("icon")
        icon_url = (icon.get("src") or "").strip() if icon is not None else ""
        if cid not in parsed:
            parsed[cid] = {"id": cid, "name": name, "names": names or [name], "icon": icon_url}
        else:
            for n in names:
                if n not in parsed[cid]["names"]:
                    parsed[cid]["names"].append(n)
            if not parsed[cid]["icon"] and icon_url:
                parsed[cid]["icon"] = icon_url
    return parsed


def download_and_parse_epg(config, base_dir=None):
    """下载并解析 EPG 数据（支持本地文件缓存与失败降级复用旧缓存）"""
    if "epg_urls" not in config or not config["epg_urls"]:
        logger.info("未配置 EPG URL，跳过 EPG 处理")
        return {}

    root_dir = base_dir or os.path.dirname(os.path.abspath(__file__))
    cache_dir_cfg = config.get("epg_cache_dir", os.path.join("data", "epg_cache"))
    cache_dir = cache_dir_cfg if os.path.isabs(cache_dir_cfg) else os.path.join(root_dir, cache_dir_cfg)
    os.makedirs(cache_dir, exist_ok=True)
    ttl_hours = float(config.get("epg_cache_ttl_hours", 18))
    ttl_sec = ttl_hours * 3600.0
    max_retries = max(0, int(config.get("download_retries", 2)))
    retry_backoff = float(config.get("download_retry_backoff", 1.5))
    headers = {
        "User-Agent": config.get("user_agent", "Mozilla/5.0"),
        "Accept": "*/*",
    }

    logger.info(f"开始加载 EPG 数据（缓存目录: {cache_dir}, 有效期: {ttl_hours:.1f}h）")
    epg_data = {}

    def _merge_parsed(parsed_map):
        for cid, rec in parsed_map.items():
            if cid not in epg_data:
                epg_data[cid] = dict(rec)
                epg_data[cid]["names"] = list(rec.get("names", [rec["name"]]))
            else:
                for n in rec.get("names", []):
                    if n not in epg_data[cid]["names"]:
                        epg_data[cid]["names"].append(n)
                if not epg_data[cid]["icon"] and rec.get("icon"):
                    epg_data[cid]["icon"] = rec["icon"]

    for epg_url in config["epg_urls"]:
        cache_path = os.path.join(cache_dir, _epg_cache_filename(epg_url))

        # 1. 优先命中有效期内本地缓存
        if os.path.exists(cache_path) and os.path.getsize(cache_path) > 64:
            age_sec = time.time() - os.path.getmtime(cache_path)
            if age_sec <= ttl_sec:
                try:
                    with open(cache_path, "rb") as f:
                        raw = f.read()
                    parsed_map = _parse_epg_xml_bytes(raw, epg_url)
                    _merge_parsed(parsed_map)
                    logger.info(
                        f"EPG 命中本地缓存 ({age_sec / 3600:.1f}h 前): {epg_url} -> {len(parsed_map)} 个频道"
                    )
                    continue
                except Exception as e:
                    logger.warning(f"读取 EPG 缓存失败，将重新下载: {cache_path}, 错误: {e}")

        # 2. 下载最新 EPG（瞬时错误轻量重试）
        logger.info(f"下载 EPG: {epg_url}")
        raw_bytes = None
        last_err = None
        for attempt in range(max_retries + 1):
            try:
                response = requests.get(epg_url, headers=headers, timeout=120)
                if response.status_code == 200 and len(response.content) > 64:
                    raw_bytes = response.content
                    last_err = None
                    break
                last_err = RuntimeError(f"HTTP {response.status_code}")
                logger.error(f"下载 EPG 失败，状态码: {response.status_code}: {epg_url}")
                break
            except _EPG_TRANSIENT_ERRORS as e:
                last_err = e
                if attempt < max_retries:
                    delay = retry_backoff * (attempt + 1)
                    logger.warning(
                        f"下载 EPG 瞬时异常({type(e).__name__})，{delay:.1f}s 后第 {attempt + 1}/{max_retries} 次重试: {epg_url}"
                    )
                    time.sleep(delay)
                else:
                    logger.error(f"下载 EPG 重试耗尽({type(e).__name__}): {epg_url}, 错误: {e}")
            except Exception as e:
                last_err = e
                logger.error(f"下载 EPG 出错: {epg_url}, 错误: {e}")
                break

        parsed_ok = False
        if raw_bytes is not None:
            try:
                parsed_map = _parse_epg_xml_bytes(raw_bytes, epg_url)
                tmp_path = cache_path + ".tmp"
                with open(tmp_path, "wb") as f:
                    f.write(raw_bytes)
                os.replace(tmp_path, cache_path)
                _merge_parsed(parsed_map)
                logger.info(f"从 {epg_url} 解析出 {len(parsed_map)} 个频道信息并写入缓存")
                parsed_ok = True
            except Exception as e:
                logger.error(f"解析 EPG XML 失败: {epg_url}, 错误: {e}")

        # 3. 下载或解析失败时降级复用旧缓存
        if not parsed_ok and os.path.exists(cache_path) and os.path.getsize(cache_path) > 64:
            try:
                age_hours = (time.time() - os.path.getmtime(cache_path)) / 3600.0
                with open(cache_path, "rb") as f:
                    stale_raw = f.read()
                parsed_map = _parse_epg_xml_bytes(stale_raw, epg_url)
                _merge_parsed(parsed_map)
                logger.warning(
                    f"EPG 下载异常，降级复用 {age_hours:.1f}h 前旧缓存: {epg_url} -> {len(parsed_map)} 个频道"
                )
            except Exception as e:
                logger.error(f"复用旧 EPG 缓存失败: {cache_path}, 错误: {e}")

    logger.info(f"EPG 数据加载完成，共收集 {len(epg_data)} 个频道信息")
    return epg_data


_EPG_CHANNEL_ALIASES = {
    "凤凰卫视中文台": ["凤凰中文", "凤凰卫视中文"],
    "凤凰卫视资讯台": ["凤凰资讯", "凤凰卫视资讯"],
    "凤凰卫视香港台": ["凤凰香港", "凤凰卫视香港"],
    "CETV-1": ["中国教育1台", "中国教育电视台1", "CETV1"],
    "CETV-2": ["中国教育2台", "中国教育电视台2", "CETV2"],
    "CETV-3": ["中国教育3台", "中国教育电视台3", "CETV3"],
    "CETV-4": ["中国教育4台", "中国教育电视台4", "CETV4"],
    "海南卫视": ["旅游卫视"],
    "大湾区卫视": ["南方卫视", "广东南方卫视"],
    "梨园频道": ["梨园"],
    "求索纪录": ["求索记录"],
    "CHC家庭影院": ["CHC家庭电影"],
    "CCTV 发现之旅": ["发现之旅"],
    "CCTV 老故事": ["老故事"],
    "CCTV 卫生健康": ["卫生健康"],
    "浙江钱江都市": ["浙江钱江", "钱江都市"],
    "浙江教科影视": ["浙江教科", "浙江教育科技"],
    "浙江民生休闲": ["浙江民生"],
    "浙江经济生活": ["浙江经视", "浙江经济"],
    "CNA 新加坡新闻": ["CNA", "新加坡国际", "Channel NewsAsia", "亚洲新闻台"],
    "CHC动作电影": ["动作电影"],
    "东森电影台": ["东森电影"],
    "纬来电影台": ["纬来电影"],
}


def _simplify_epg_name(name):
    if not name:
        return ""
    return re.sub(r"[^\w+\u4e00-\u9fff]", "", name.lower())


def _epg_lookup_candidates(title):
    """根据规范化频道名生成按优先级排序的 EPG 查找键"""
    candidates = []
    seen = set()

    def add(s):
        k = _simplify_epg_name(s)
        if k and k not in seen:
            seen.add(k)
            candidates.append(k)

    add(title)

    # 显式别名
    for alias in _EPG_CHANNEL_ALIASES.get(title, []):
        add(alias)

    # CCTV-5+ / CCTV-4K / CCTV-8K / CCTV-4 欧洲/美洲 / CCTV-1..17 缩写匹配
    m_plus = re.match(r"^CCTV[-\s]?5\+", title, re.IGNORECASE)
    if m_plus:
        add("CCTV5+")
    m_4k = re.match(r"^CCTV[-\s]?([48]K)\b", title, re.IGNORECASE)
    if m_4k:
        add(f"CCTV{m_4k.group(1)}")
    if re.match(r"^CCTV[-\s]?4\s*欧洲", title, re.IGNORECASE):
        add("CCTV4欧洲")
        add("CCTV4EUO")
    elif re.match(r"^CCTV[-\s]?4\s*美洲", title, re.IGNORECASE):
        add("CCTV4美洲")
        add("CCTV4AME")
    else:
        m_num = re.match(r"^CCTV[-\s]?(\d+)(?!\+)", title, re.IGNORECASE)
        if m_num:
            add(f"CCTV{m_num.group(1)}")

    # CCTV 付费频道：CCTV 风云足球 -> CCTV风云足球 / 风云足球
    m_cctv_pay = re.match(r"^CCTV\s+(.+)$", title, re.IGNORECASE)
    if m_cctv_pay:
        add(m_cctv_pay.group(1))

    # 去掉常见末尾“频道/电视台/台”再尝试（仅长中文名，避免误匹配）
    for suffix in ("电视台", "频道", "台"):
        if title.endswith(suffix) and len(title) - len(suffix) >= 3:
            add(title[: -len(suffix)])

    return candidates


def match_channels_with_epg(sources_data, epg_data, config):
    """将频道与 EPG 数据匹配，补充 tvg-id 与缺失台标（优先非纯数字语义 tvg-id）"""
    if not epg_data:
        return sources_data

    logger.info("开始匹配频道与 EPG 数据")

    epg_index = {}

    def _register(key, epg_id):
        if not key:
            return
        cur = epg_index.get(key)
        if cur is None:
            epg_index[key] = epg_id
        elif cur.isdigit() and not epg_id.isdigit():
            # 优先使用语义 ID（如 CCTV1）而非纯数字 ID（如 1）
            epg_index[key] = epg_id

    for epg_id, data in epg_data.items():
        if epg_id == "9999":
            continue
        if not epg_id.isdigit():
            _register(_simplify_epg_name(epg_id), epg_id)
        for dname in data.get("names") or [data.get("name", "")]:
            _register(_simplify_epg_name(dname), epg_id)

    matched_count = 0
    for channel_id, data in sources_data.items():
        info = data["info"]
        title = info.get("title") or channel_id

        matched_epg_id = None
        for cand_key in _epg_lookup_candidates(title):
            if cand_key in epg_index:
                matched_epg_id = epg_index[cand_key]
                break

        if matched_epg_id is None:
            existing_id = info.get("tvg-id", "")
            if existing_id and existing_id in epg_data:
                matched_epg_id = existing_id
            elif channel_id in epg_data:
                matched_epg_id = channel_id

        if matched_epg_id is not None:
            rec = epg_data[matched_epg_id]
            info["tvg-id"] = rec["id"]
            if not info.get("tvg-logo") and rec.get("icon"):
                info["tvg-logo"] = rec["icon"]
            matched_count += 1

    logger.info(f"频道与 EPG 匹配完成，成功匹配 {matched_count}/{len(sources_data)} 个频道")
    return sources_data


def should_exclude_channel(info, url, config):
    """检查是否应该排除某个频道或源"""
    low_url = url.lower()
    for excluded_source in config.get("excluded_sources", []):
        if excluded_source.lower() in low_url:
            return True
    title = info.get("title", "")
    group = info.get("group-title", "")
    tvg_id = info.get("tvg-id", "")
    if is_junk_channel(title, group) or is_drop_channel(title, group) or is_non_zh_en_channel(title, group, tvg_id):
        return True
    return False


def _source_host(url):
    """提取源的主机名/IP，用于同频道主备异主机去重"""
    try:
        return (urlparse(url).hostname or url).lower()
    except Exception:
        return url


def _source_rank_key(src, latency_threshold):
    """统一排序键：延迟及格 > 有音轨 > 分辨率档位 > 历史连续稳定 > 码率 > 延迟"""
    lat = src["latency"]
    h = int(src.get("height", 0))
    br = int(src.get("bitrate", 0))
    has_audio = 0 if src.get("has_audio", True) else 1
    streak = int(src.get("streak", 0))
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
    streak_bonus = 0 if streak >= 2 else 1
    return (0 if lat <= latency_threshold else 1, has_audio, res_tier, -h, streak_bonus, -br, lat)


def max_sources_for_channel(info, config):
    """按频道所属分组返回备用源数量上限（核心分组支持独立上限）"""
    default_max = int(config.get("max_sources_per_channel", 2))
    by_cat = config.get("max_sources_by_category") or {}
    if not by_cat:
        return default_max
    cat = classify_channel(
        info.get("title", ""),
        info.get("group-title", ""),
        info.get("tvg-id", ""),
    )
    if cat and cat in by_cat:
        return int(by_cat[cat])
    return default_max


def organize_channels(sources_data, config):
    """整理频道：先按规范名称聚合全部有效源，再按画质+稳定性+延迟选出不同主机的 Top N"""
    logger.info("开始整理频道...")
    lat_thr = float(config.get("latency_threshold", 3.0))

    # 第一步：按规范频道名聚合全部有效源（修复旧版覆盖丢源和丢失 height/bitrate 的 Bug）
    compiled_map = _compile_name_map(config)
    grouped = {}  # title -> {"info": dict, "candidates": dict[url -> src_dict]}
    for channel_id, data in sources_data.items():
        info = dict(data["info"])
        raw_title = (info.get("title") or "").strip()
        if not raw_title:
            continue
        title = normalize_channel_name(raw_title, config, compiled_map)
        info["title"] = title
        info["tvg-name"] = title

        valid_list = []
        for s in data["sources"]:
            if not s.get("valid"):
                continue
            url = s["url"]
            if should_exclude_channel(info, url, config):
                continue
            # 兼容顶层字段与嵌套 quality 字典
            q = s.get("quality") or {}
            src_rec = {
                "url": url,
                "latency": float(s.get("latency", 99.0)),
                "height": int(s.get("height", q.get("height", 0)) or 0),
                "width": int(s.get("width", q.get("width", 0)) or 0),
                "bitrate": int(s.get("bitrate", q.get("bitrate", 0)) or 0),
                "has_audio": bool(s.get("has_audio", q.get("has_audio", True))),
                "streak": int(s.get("streak", q.get("streak", 1)) or 0),
            }
            valid_list.append(src_rec)

        if not valid_list:
            continue

        if title not in grouped:
            grouped[title] = {"info": dict(info), "candidates": {}}
        else:
            grouped[title]["info"] = _merge_channel_info(grouped[title]["info"], info, title)

        cands = grouped[title]["candidates"]
        for rec in valid_list:
            u = rec["url"]
            if u not in cands or _source_rank_key(rec, lat_thr) < _source_rank_key(cands[u], lat_thr):
                cands[u] = rec

    # 第二步：对每个频道排序并按分组上限选出不同主机的 Top N 源
    channels_by_name = {}
    for title, entry in grouped.items():
        limit = max_sources_for_channel(entry["info"], config)
        sorted_srcs = sorted(entry["candidates"].values(), key=lambda x: _source_rank_key(x, lat_thr))
        best_sources = []
        seen_hosts = set()
        for rec in sorted_srcs:
            host = _source_host(rec["url"])
            if host in seen_hosts:
                continue
            seen_hosts.add(host)
            best_sources.append(rec)
            if len(best_sources) >= limit:
                break
        if best_sources:
            channels_by_name[title] = {
                "info": entry["info"],
                "sources": [x["url"] for x in best_sources],
                "meta": best_sources,
                "latency": best_sources[0]["latency"],
            }

    logger.info(f"频道整理完成，共 {len(channels_by_name)} 个唯一频道")
    return channels_by_name


# 省份关键词映射表
PROVINCE_KEYWORDS = {
    "北京": ["北京", "BTV", "BRTV", "卡酷"],
    "上海": ["上海", "东方财经", "东方影视", "五星体育", "第一财经", "哈哈炫动", "纪实人文", "都市频道-上海", "新闻综合-上海", "崇明", "游戏风云", "生活时尚", "淘娱乐", "淘萌宠", "乐游", "金色学堂"],
    "天津": ["天津", "TJTV"],
    "重庆": ["重庆", "渝", "铜梁"],
    "广东": [
        "广东", "广州", "深圳", "东莞", "佛山", "珠海", "汕头", "湛江", "中山", "惠州",
        "江门", "肇庆", "茂名", "韶关", "梅州", "潮州", "揭阳", "清远", "阳江", "云浮",
        "河源", "汕尾", "珠江", "岭南", "南方", "嘉佳", "南国都市",
    ],
    "浙江": [
        "浙江", "杭州", "宁波", "温州", "嘉兴", "湖州", "绍兴", "金华", "衢州",
        "舟山", "台州", "丽水", "余姚", "慈溪", "义乌", "诸暨", "瑞安", "乐清",
        "缙云", "新昌", "兰溪", "象山", "武义", "永嘉", "苍南", "平湖", "海宁",
        "上虞", "萧山", "余杭", "衢江", "开化", "云和", "庆元", "龙泉", "龙游",
        "普陀", "嵊州", "临海", "文成", "青田", "东阳", "洞头", "中国蓝", "钱江", "华数",
    ],
    "江苏": [
        "江苏", "南京", "苏州", "无锡", "常州", "南通", "镇江", "扬州", "淮安",
        "连云港", "盐城", "宿迁", "泰州", "徐州", "新沂", "武进", "溧水", "靖江", "优漫", "句容", "常熟",
    ],
    "湖南": [
        "湖南", "长沙", "株洲", "湘潭", "衡阳", "邵阳", "岳阳", "常德", "张家界",
        "益阳", "郴州", "永州", "怀化", "娄底", "湘西", "金鹰", "潇湘", "芒果", "茶频道",
    ],
    "湖北": [
        "湖北", "武汉", "黄石", "十堰", "荆州", "荆门", "宜昌", "鄂州", "孝感",
        "黄冈", "咸宁", "随州", "恩施", "仙桃", "潜江", "天门", "神农架", "江夏", "垄上", "麻城",
    ],
    "四川": [
        "四川", "成都", "绵阳", "德阳", "广元", "遂宁", "内江", "乐山", "南充",
        "眉山", "宜宾", "广安", "达州", "雅安", "巴中", "资阳", "阿坝", "甘孜",
        "凉山", "叙州", "蓬安", "旺苍", "南部", "松潘", "黑水", "汶川", "泸州",
        "泸县", "大竹", "开江", "夹江", "营山", "金堂", "青川", "荥经",
    ],
    "山东": [
        "山东", "济南", "青岛", "淄博", "枣庄", "东营", "烟台", "潍坊", "济宁",
        "泰安", "威海", "日照", "莱芜", "临沂", "德州", "聊城", "滨州", "菏泽", "齐鲁",
    ],
    "河南": [
        "河南", "郑州", "开封", "洛阳", "平顶山", "安阳", "鹤壁", "新乡", "焦作",
        "濮阳", "许昌", "漯河", "三门峡", "南阳", "商丘", "信阳", "周口", "驻马店",
        "沁阳", "泌阳", "郸城", "永城", "荥阳", "梨园", "文物宝库", "武术世界",
    ],
    "河北": [
        "河北", "石家庄", "唐山", "秦皇岛", "邯郸", "邢台", "保定", "张家口",
        "承德", "沧州", "廊坊", "衡水", "双滦", "涉县", "涞水", "清苑", "青县", "滦平", "平泉",
    ],
    "山西": ["山西", "太原", "大同", "朔州", "忻州", "阳泉", "长治", "晋城", "晋中", "运城", "临汾", "吕梁", "太谷", "武乡", "定襄", "汾西", "长子", "闻喜"],
    "陕西": ["陕西", "西安", "铜川", "宝鸡", "咸阳", "渭南", "延安", "汉中", "榆林", "安康", "商洛", "秦腔"],
    "辽宁": ["辽宁", "沈阳", "大连", "鞍山", "抚顺", "本溪", "丹东", "锦州", "营口", "阜新", "辽阳", "盘锦", "铁岭", "朝阳", "葫芦岛"],
    "吉林": ["吉林", "长春", "四平", "辽源", "通化", "松原", "白城", "延边", "白山", "农安", "舒兰", "辉南", "珲春"],
    "黑龙江": ["黑龙江", "哈尔滨", "齐齐哈尔", "牡丹江", "佳木斯", "大庆", "鸡西", "鹤岗", "双鸭山", "伊春", "七台河", "黑河", "绥化", "大兴安岭"],
    "安徽": ["安徽", "合肥", "芜湖", "蚌埠", "淮南", "马鞍山", "淮北", "铜陵", "安庆", "黄山", "滁州", "阜阳", "宿州", "巢湖", "六安", "亳州", "池州", "宣城", "固镇", "祁门", "涡阳", "阜南"],
    "福建": ["福建", "福州", "厦门", "莆田", "三明", "泉州", "漳州", "南平", "龙岩", "宁德", "海峡"],
    "江西": ["江西", "南昌", "景德镇", "萍乡", "九江", "新余", "鹰潭", "赣州", "吉安", "宜春", "抚州", "上饶"],
    "广西": ["广西", "南宁", "柳州", "桂林", "梧州", "北海", "防城港", "钦州", "贵港", "玉林", "百色", "贺州", "河池", "来宾", "崇左", "灌阳", "凌云"],
    "云南": ["云南", "昆明", "曲靖", "玉溪", "保山", "昭通", "丽江", "普洱", "临沧", "楚雄", "红河", "文山", "西双版纳", "大理", "德宏", "怒江", "迪庆"],
    "贵州": ["贵州", "贵阳", "六盘水", "遵义", "安顺", "毕节", "铜仁", "黔西南", "黔东南", "黔南", "仁怀"],
    "甘肃": ["甘肃", "兰州", "嘉峪关", "金昌", "白银", "天水", "武威", "张掖", "平凉", "酒泉", "庆阳", "定西", "陇南", "临夏", "甘南", "金川"],
    "新疆": ["新疆", "乌鲁木齐", "克拉玛依", "吐鲁番", "哈密", "和田", "阿克苏", "喀什", "伊犁", "塔城", "阿勒泰", "博尔塔拉", "昌吉", "巴音郭楞", "克孜勒苏", "兵团"],
    "西藏": ["西藏", "拉萨", "昌都", "山南", "日喀则", "那曲", "阿里", "林芝"],
    "青海": ["青海", "西宁", "海东", "海北", "黄南", "果洛", "玉树", "海西"],
    "宁夏": ["宁夏", "银川", "石嘴山", "吴忠", "固原", "中卫"],
    "内蒙古": ["内蒙古", "内蒙", "呼和浩特", "包头", "乌海", "赤峰", "通辽", "鄂尔多斯", "呼伦贝尔", "巴彦淖尔", "乌兰察布", "兴安", "锡林郭勒", "阿拉善"],
    "海南": ["海南", "海口", "三亚", "三沙", "儋州"],
}

_WEISHI_NAMES = {
    "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "深圳卫视",
    "广东卫视", "安徽卫视", "山东卫视", "四川卫视", "重庆卫视", "辽宁卫视",
    "黑龙江卫视", "吉林卫视", "河南卫视", "湖北卫视", "河北卫视", "山西卫视",
    "贵州卫视", "云南卫视", "广西卫视", "新疆卫视", "西藏卫视", "宁夏卫视",
    "内蒙古卫视", "青海卫视", "甘肃卫视", "陕西卫视", "江西卫视", "东南卫视",
    "福建卫视", "海峡卫视", "海南卫视", "天津卫视", "大湾区卫视", "兵团卫视",
    "三沙卫视", "厦门卫视", "农林卫视", "康巴卫视", "旅游卫视",
}

_MAJOR_WEISHI_ORDER = [
    "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "广东卫视", "深圳卫视",
    "山东卫视", "安徽卫视", "湖北卫视", "四川卫视", "河南卫视", "河北卫视", "重庆卫视",
    "天津卫视", "辽宁卫视", "黑龙江卫视", "吉林卫视", "东南卫视", "江西卫视", "广西卫视",
    "云南卫视", "贵州卫视", "山西卫视", "陕西卫视", "甘肃卫视", "青海卫视", "宁夏卫视",
    "内蒙古卫视", "新疆卫视", "西藏卫视", "海南卫视",
    "大湾区卫视", "海峡卫视", "厦门卫视", "农林卫视", "三沙卫视", "兵团卫视",
]

# 「特色」分组：全国性行业/数字付费频道（按实用度排序）
_FEATURE_PRIORITY = [
    "第一财经", "中国天气", "游戏风云", "梨园频道", "文物宝库", "茶频道",
    "快乐垂钓", "四海钓鱼", "武术世界", "天元围棋", "生活时尚", "乐游",
    "金色学堂", "CETV-1", "CETV-3", "早期教育", "中国交通",
    "重庆汽摩", "华数魅力时尚", "淘娱乐", "淘萌宠",
]

_FEATURE_TITLE_RE = re.compile(
    r"^(?:第一财经|中国天气|游戏风云|梨园频道|文物宝库|茶频道|快乐垂钓|四海钓鱼|"
    r"武术世界|天元围棋|生活时尚|乐游|金色学堂|cetv[-\s]?[13]|早期教育|中国交通|"
    r"重庆汽摩|华数魅力时尚|淘娱乐|淘萌宠|先锋书画|书画频道|国学频道|收藏天下|摄影频道|环球旅游)$",
    re.IGNORECASE,
)

# 省级、直辖市与省会/副省级/核心大城市前缀（用于影视台分级与地方台省会置顶）
_PROVINCIAL_OR_CORE_CITY_PREFIXES = (
    "北京", "上海", "天津", "重庆",
    "广东", "广州", "深圳", "珠江", "南国都市",
    "浙江", "杭州", "宁波", "钱江",
    "江苏", "南京", "苏州", "无锡",
    "湖南", "长沙",
    "湖北", "武汉",
    "四川", "成都",
    "山东", "济南", "青岛", "齐鲁",
    "河南", "郑州",
    "河北", "石家庄",
    "山西", "太原",
    "陕西", "西安",
    "辽宁", "沈阳", "大连",
    "吉林", "长春",
    "黑龙江", "哈尔滨",
    "安徽", "合肥",
    "福建", "福州", "厦门",
    "江西", "南昌",
    "广西", "南宁",
    "云南", "昆明",
    "贵州", "贵阳",
    "甘肃", "兰州",
    "新疆", "乌鲁木齐",
    "西藏", "拉萨",
    "青海", "西宁",
    "宁夏", "银川",
    "内蒙古", "内蒙", "呼和浩特",
    "海南", "海口",
)

# 省级直属前缀（在同省 Tier 0 中略优于省会/重点市级台）
_PROVINCE_DIRECT_PREFIXES = (
    "北京", "上海", "天津", "重庆",
    "广东", "珠江", "浙江", "钱江", "江苏", "湖南", "湖北", "四川",
    "山东", "齐鲁", "河南", "河北", "山西", "陕西", "辽宁", "吉林",
    "黑龙江", "安徽", "福建", "江西", "广西", "云南", "贵州", "甘肃",
    "新疆", "西藏", "青海", "宁夏", "内蒙古", "内蒙", "海南",
)

# 地级市/自治州/兵团师级前缀（在地方台中排在省级/省会台之后、县区级台之前）
_PREFECTURE_CITY_PREFIXES = (
    # 广东
    "东莞", "佛山", "珠海", "汕头", "湛江", "中山", "惠州", "江门", "肇庆",
    "茂名", "韶关", "梅州", "潮州", "揭阳", "清远", "阳江", "云浮", "河源", "汕尾",
    # 浙江
    "温州", "嘉兴", "湖州", "绍兴", "金华", "衢州", "舟山", "台州", "丽水",
    # 江苏
    "南通", "徐州", "淮安", "常州", "镇江", "扬州", "连云港", "盐城", "宿迁", "泰州",
    # 湖南
    "株洲", "湘潭", "衡阳", "邵阳", "岳阳", "常德", "张家界", "益阳", "郴州", "永州", "怀化", "娄底", "湘西",
    # 湖北
    "黄石", "十堰", "荆州", "荆门", "宜昌", "襄阳", "鄂州", "孝感", "黄冈", "咸宁", "随州", "恩施",
    # 四川
    "绵阳", "德阳", "广元", "遂宁", "内江", "乐山", "南充", "眉山", "宜宾",
    "广安", "达州", "雅安", "巴中", "资阳", "阿坝", "甘孜", "凉山", "泸州",
    # 山东
    "淄博", "枣庄", "东营", "烟台", "潍坊", "济宁", "泰安", "威海", "日照", "临沂", "德州", "聊城", "滨州", "菏泽",
    # 河南
    "开封", "洛阳", "平顶山", "安阳", "鹤壁", "新乡", "焦作", "濮阳", "许昌", "漯河", "三门峡", "南阳", "商丘", "信阳", "周口", "驻马店",
    # 河北
    "唐山", "秦皇岛", "邯郸", "邢台", "保定", "张家口", "承德", "沧州", "廊坊", "衡水",
    # 山西
    "大同", "朔州", "忻州", "阳泉", "长治", "晋城", "晋中", "运城", "临汾", "吕梁",
    # 陕西
    "铜川", "宝鸡", "咸阳", "渭南", "延安", "汉中", "榆林", "安康", "商洛",
    # 辽宁
    "鞍山", "抚顺", "本溪", "丹东", "锦州", "营口", "阜新", "辽阳", "盘锦", "铁岭", "朝阳", "葫芦岛",
    # 吉林
    "四平", "辽源", "通化", "松原", "白城", "延边", "白山",
    # 黑龙江
    "齐齐哈尔", "牡丹江", "佳木斯", "大庆", "鸡西", "鹤岗", "双鸭山", "伊春", "七台河", "黑河", "绥化", "大兴安岭",
    # 安徽
    "芜湖", "蚌埠", "淮南", "马鞍山", "淮北", "铜陵", "安庆", "黄山", "滁州", "阜阳", "宿州", "六安", "亳州", "池州", "宣城",
    # 福建
    "莆田", "三明", "泉州", "漳州", "南平", "龙岩", "宁德",
    # 江西
    "景德镇", "萍乡", "九江", "新余", "鹰潭", "赣州", "吉安", "宜春", "抚州", "上饶",
    # 广西
    "柳州", "桂林", "梧州", "北海", "防城港", "钦州", "贵港", "玉林", "百色", "贺州", "河池", "来宾", "崇左",
    # 云贵甘宁青新蒙琼
    "曲靖", "玉溪", "保山", "昭通", "丽江", "普洱", "临沧", "楚雄", "红河", "文山", "西双版纳", "大理", "德宏", "怒江", "迪庆",
    "六盘水", "遵义", "安顺", "毕节", "铜仁", "黔西南", "黔东南", "黔南",
    "嘉峪关", "金昌", "白银", "天水", "武威", "张掖", "平凉", "酒泉", "庆阳", "定西", "陇南", "临夏", "甘南",
    "克拉玛依", "吐鲁番", "哈密", "和田", "阿克苏", "喀什", "伊犁", "塔城", "阿勒泰", "博尔塔拉", "昌吉", "巴音郭楞", "克孜勒苏", "兵团",
    "包头", "乌海", "赤峰", "通辽", "鄂尔多斯", "呼伦贝尔", "巴彦淖尔", "乌兰察布", "兴安", "锡林郭勒", "阿拉善",
    "三亚", "三沙", "儋州",
)

# 地方台省份排序（直辖市与重点省市靠前）
_LOCAL_PROVINCE_ORDER = [
    "北京", "上海", "广东", "浙江", "江苏", "湖南", "湖北", "四川",
    "山东", "河南", "河北", "陕西", "辽宁", "吉林", "黑龙江",
    "福建", "江西", "广西", "安徽", "重庆", "天津", "山西",
    "云南", "贵州", "甘肃", "内蒙古", "新疆", "宁夏", "青海", "西藏", "海南",
]


_CN_PINYIN_PROVINCES = {
    "北京": ["beijing", "btv", "brtv"],
    "上海": ["shanghai", "dragon tv"],
    "天津": ["tianjin", "tjtv"],
    "重庆": ["chongqing"],
    "广东": ["guangdong", "guangzhou", "shenzhen", "dongguan", "foshan", "zhuhai", "shantou", "gdtv", "sztv"],
    "浙江": ["zhejiang", "hangzhou", "ningbo", "wenzhou", "qianjiang", "shaoxing", "jinhua", "jiaxing", "huzhou", "taizhou"],
    "江苏": ["jiangsu", "nanjing", "suzhou", "wuxi", "changzhou", "nantong", "xuzhou", "yangzhou"],
    "湖南": ["hunan", "changsha"],
    "湖北": ["hubei", "wuhan", "yichang", "jingmen", "sanxia"],
    "四川": ["sichuan", "chengdu", "kangba"],
    "山东": ["shandong", "jinan", "qingdao", "qilu"],
    "河南": ["henan", "zhengzhou"],
    "河北": ["hebei", "shijiazhuang", "handan", "tangshan", "baoding"],
    "山西": ["shanxi", "taiyuan", "shuozhou", "datong"],
    "陕西": ["shaanxi", "xian", "xi'an"],
    "辽宁": ["liaoning", "shenyang", "dalian"],
    "吉林": ["jilin", "changchun", "baicheng", "siping", "tonghua", "yanbian"],
    "黑龙江": ["heilongjiang", "harbin", "haerbin"],
    "安徽": ["anhui", "hefei"],
    "福建": ["fujian", "fuzhou", "fztv", "xiamen", "haixia"],
    "江西": ["jiangxi", "nanchang"],
    "广西": ["guangxi", "nanning", "guilin"],
    "云南": ["yunnan", "kunming"],
    "贵州": ["guizhou", "guiyang"],
    "甘肃": ["gansu", "lanzhou"],
    "新疆": ["xinjiang", "urumqi"],
    "西藏": ["xizang", "tibet", "lhasa"],
    "青海": ["qinghai", "xining", "ando"],
    "宁夏": ["ningxia", "yinchuan"],
    "内蒙古": ["inner mongolia", "neimenggu", "chifeng", "hohhot"],
    "海南": ["hainan", "haikou", "sansha"],
}

_PROVINCE_ORDER = list(PROVINCE_KEYWORDS.keys())


def _match_cn_province(name, group=""):
    for prov, kws in PROVINCE_KEYWORDS.items():
        if any(kw in name for kw in kws):
            return prov
    n = name.lower()
    for prov, kws in _CN_PINYIN_PROVINCES.items():
        if any(kw in n for kw in kws):
            return prov
    if group:
        for prov in PROVINCE_KEYWORDS:
            if prov in group:
                return prov
    return ""


_REAL_TV_MOVIE_BRAND_RE = re.compile(
    r"^(?:chc|华数|newtv|ihot|百视通|东方影视|欢笑剧场|都市剧场|求索)|"
    r"(?<![a-z0-9])(?:hbo|cinemax|showtime|starz)(?![a-z0-9])",
    re.IGNORECASE,
)

_HKTW_MOVIE_RE = re.compile(
    r"(?<![a-z0-9])(?:hbo|cinemax|showtime|starz)(?![a-z0-9])|\b(?:movie|cinema)\b|电影|電影|影院",
    re.IGNORECASE,
)

_ANIME_CAROUSEL_RE = re.compile(
    r"^(?:哆啦a梦|灌篮高手|蜡笔小新|名侦探柯南|海贼王|火影忍者|七龙珠|龙珠|"
    r"猫和老鼠|樱桃小丸子|奥特曼|海绵宝宝|喜羊羊(?:与灰太狼)?|熊出没|倒霉熊|大头儿子|"
    r"黑猫警长|葫芦娃|宝可梦|精灵宝可梦|数码宝贝)$",
    re.IGNORECASE,
)

# 轮播/点播单部剧集与纯 UGC 轮播直播间共性特征（前置拦截，防止漏入体育/少儿/纪录/地方台）
_CAROUSEL_URL_RE = re.compile(
    r"(?:/(?:yy|huya|douyu|bilibili|bili)/|lbds\.us\.ci|/live/(?:lb|vl)[a-z0-9_]+\.m3u8)",
    re.IGNORECASE,
)
_CAROUSEL_SEASON_RE = re.compile(r"第[一二三四五六七八九十\d]+[季部集]")
_CAROUSEL_GROUP_KEYWORD_RE = re.compile(r"轮播|经典剧场|虎牙|斗鱼|yy|解说|电视剧", re.IGNORECASE)

_CAROUSEL_DRAMA_ORDER = [
    "三国演义", "红楼梦", "水浒传", "新水浒传", "西游记",
    "康熙王朝", "雍正王朝", "铁齿铜牙纪晓岚", "神探狄仁杰第三部",
    "武林外传", "爱情公寓", "父母爱情", "亮剑", "雪豹", "闯关东",
    "庆余年", "陈情令", "鬼吹灯之精绝古城", "无心法师",
    "倚天屠龙记", "天龙八部", "射雕英雄传", "神雕侠侣", "笑傲江湖", "鹿鼎记",
    "大唐双龙传", "寻秦记", "楚汉骄雄", "封神榜", "新白娘子传奇", "隋唐英雄传", "钟馗传说",
    "上海滩", "大时代", "创世纪", "笑看风云", "金枝欲孽",
    "陀枪师姐", "刑事侦缉档案", "法政先锋", "鉴证实录", "洗冤录", "妙手仁心",
    "扫黄先锋", "野蛮亲家",
]
_CAROUSEL_DRAMA_SET = set(_CAROUSEL_DRAMA_ORDER)

_CAROUSEL_DRAMA_EXTRA_RE = re.compile(
    r"^(?:鬼吹灯|神探狄仁杰|亮剑|雪豹|甄嬛传|琅琊榜|潜伏|人民的名义|狂飙|大宅门|仙剑|还珠格格|情深深雨濛濛|家有儿女|乡村爱情|我的体育老师)",
    re.IGNORECASE,
)

_CAROUSEL_STAR_ORDER = [
    "周星驰电影", "刘德华电影", "成龙电影", "李连杰电影", "林正英电影",
    "古天乐电影", "梁家辉电影", "洪金宝电影", "王晶电影", "黄渤电影",
    "强森电影", "斯坦森电影", "许冠英电影", "狄仁杰电影",
]

_CAROUSEL_GENRE_ORDER = [
    "功夫电影", "武侠电影", "金庸武侠", "动作片", "战争电影", "枪战电影",
    "犯罪电影", "黑帮电影", "谍战电影", "丧尸电影", "盗墓电影", "怪兽电影",
    "灾难片", "末日电影合集", "死神来了", "玄幻电影", "古装片", "热血电影",
    "贺岁电影", "喜剧专场", "搞笑喜剧", "喜剧影院", "搞笑恐怖",
    "高能反转", "精选电影", "经典女神", "不挤影院", "喜乐影院",
]

_CAROUSEL_ANIME_ORDER = [
    "哆啦A梦", "灌篮高手", "蜡笔小新", "名侦探柯南", "海贼王", "火影忍者",
    "七龙珠", "猫和老鼠", "樱桃小丸子", "奥特曼", "海绵宝宝",
]

_CAROUSEL_TITLE_RE = re.compile(
    r"^(?:电影[_]|解说_|电影(?:丧尸|动作|周星|战争|犯罪|谍战))|"
    r"(?:周星驰|刘德华|成龙|强森|王晶|黄渤|古天乐|李连杰|林正英|洪金宝|斯坦森|许冠英|梁家辉|狄仁杰)(?:电影)?$|"
    r"^(?:功夫电影|古装片|灾难片|战争电影|枪战电影|武侠电影|玄幻电影|谍战电影|贺岁电影|丧尸电影|动作片|犯罪电影|"
    r"盗墓电影|怪兽电影|热血电影|黑帮电影|喜剧专场|搞笑喜剧|搞笑恐怖|死神来了|经典女神|高能反转|"
    r"不挤影院|喜乐影院|精选电影|喜剧影院|末日电影合集|金庸武侠|笑看风云|赛车|赛车电影)$",
    re.IGNORECASE,
)

_CAROUSEL_GROUPS = {"电影", "电影频道", "电视剧", "解说频道", "轮播", "虎牙", "斗鱼", "yy轮播"}

_LOCAL_NEWS_GUARD_RE = re.compile(r"新闻|综合|生活|都市|经济|农业|民生|公共")

_DOC_PRIORITY = [
    "CGTN 纪录", "CCTV 发现之旅", "金鹰纪实", "求索纪录", "全纪实", "之江纪录", "美食星球",
]

_SP_PRIORITY = [
    "CCTV-5 体育", "CCTV-5+ 体育赛事", "CCTV-16 奥林匹克",
    "CCTV 风云足球", "CCTV 高尔夫·网球", "CCTV 台球",
    "五星体育", "广东体育", "北京体育休闲", "天津体育",
    "山东体育", "江苏体育休闲", "陕西体育休闲", "劲爆体育",
    "魅力足球", "睛彩竞技", "先锋乒羽", "爱体育",
    "纬来体育", "爱尔达体育1台", "爱尔达体育2台", "爱尔达体育3台", "爱尔达体育4台",
]

_MOVIE_TIER0_ORDER = ["HBO", "HBO强档巨献", "HBO Hits", "HBO Family", "Cinemax", "Showtime", "Starz"]
_MOVIE_TIER1_ORDER = ["CHC动作电影", "CHC家庭影院", "CHC影迷电影"]
_MOVIE_TIER2_ORDER = ["东森电影台", "纬来电影台", "卫视电影台", "星卫电影台"]
_MOVIE_TIER3_ORDER = [
    "华数星影", "华数喜剧影院", "华数武侠剧场", "华数城市剧场",
    "东方影视", "欢笑剧场", "都市剧场",
]
_MOVIE_TIER4_ORDER = [
    "浙江影视", "浙江教科影视", "湖南电影", "湖南电视剧",
    "福建电视剧", "辽宁影视剧", "陕西西部电影", "黑龙江影视",
    "苏州电影娱乐", "南宁影视娱乐",
]

_HKTW_PHOENIX_ORDER = ["凤凰卫视中文台", "凤凰卫视资讯台", "凤凰卫视香港台"]
_HKTW_HK_ORDER = [
    "翡翠台", "明珠台", "TVBPlus", "TVB J2", "无线新闻", "无线财经",
    "ViuTV", "HOY TV", "星空卫视", "香港卫视", "有线新闻", "Now新闻",
    "港台电视", "本港台", "澳视", "澳门莲花",
]
_HKTW_TW_ORDER = [
    "TVBS新闻台", "TVBS亚洲台", "TVBS欢乐台", "中天新闻台",
    "东森新闻台", "东森财经台", "东森超视", "东森美洲卫视",
    "台视", "台视新闻台", "中视", "中视经典", "中视菁采台", "中视新闻台",
    "华视", "华视新闻台", "民视", "民视新闻台",
    "三立新闻台", "三立都会台", "公视", "纬来精彩台",
    "镜电视新闻台", "寰宇新闻台", "年代新闻台", "壹电视新闻台",
]

_KIDS_TIER0_ORDER = ["金鹰卡通", "卡酷少儿", "哈哈炫动", "嘉佳卡通", "优漫卡通"]
_KIDS_TIER1_ORDER = ["动漫秀场", "睛彩青少", "华数动画", "华数少儿动画"]

_INTL_NEWS_ORDER = [
    "CNN", "CNA 新加坡新闻", "BBC World News", "BBC News", "BBC",
    "Sky News", "Bloomberg", "CNBC", "RT News", "Fox News",
    "ABC News", "CBS News", "NBC News", "Euronews",
]
_INTL_NICHE_RE = re.compile(r"clubland|english\s*club|music|mtv", re.IGNORECASE)


def _has_chinese(text):
    return bool(re.search(r"[\u4e00-\u9fff]", text or ""))


def _intl_sports_rank(name):
    low = name.lower()
    if low.startswith("espn"):
        return (0, name)
    if "real madrid" in low:
        return (1, name)
    if low.startswith(("sky sports", "tnt sports", "fox sports", "nbc sports", "bein", "eurosport")):
        return (2, name)
    if low == "w-sport":
        return (3, name)
    if low == "fightbox":
        return (4, name)
    if "golf" in low:
        return (6, name)
    return (5, name)


def _is_real_tv_movie_channel(name, group=""):
    """判断是否为正经广播电视影视频道（而非单部/专题轮播台）"""
    n = (name or "").lower()
    g = (group or "").lower()
    if _REAL_TV_MOVIE_BRAND_RE.search(name):
        if re.search(r"影视|电影|影院|剧场|电视剧|星影|movie|cinema|film|hbo|cinemax|showtime|starz", n) or g == "newtv":
            return True
    if g == "newtv" and re.search(r"电影|影视|剧场|影院", n):
        return True
    if (
        name.startswith(_PROVINCIAL_OR_CORE_CITY_PREFIXES)
        and re.search(r"影视|电影|影院|剧场|电视剧", n)
        and not _CAROUSEL_TITLE_RE.search(name)
    ):
        return True
    if not _has_chinese(name) and (re.search(r"movie|cinema|film", n) or "movies" in g):
        return True
    return False


def is_carousel_channel(name, group="", urls=None):
    """共性轮播/点播频道识别（统一结合流媒体平台 URL、上游轮播分组与单部剧集/动画标题特征）"""
    if not name or _is_real_tv_movie_channel(name, group):
        return False

    g = (group or "").strip().lower()

    # 1. 纯 UGC/轮播平台流（所有有效线路全部来自 YY/虎牙/斗鱼/B站/轮播站）-> 必然是轮播
    if urls:
        str_urls = [u if isinstance(u, str) else u.get("url", "") for u in urls]
        str_urls = [u for u in str_urls if u]
        if str_urls and all(_CAROUSEL_URL_RE.search(u) for u in str_urls):
            return True

    # 2. 单部动画/剧集/专题电影标题特征（含「第X季/第X部/第X集」等单部剧集轮播）
    if (
        _ANIME_CAROUSEL_RE.search(name)
        or name in _CAROUSEL_DRAMA_SET
        or _CAROUSEL_DRAMA_EXTRA_RE.search(name)
        or _CAROUSEL_TITLE_RE.search(name)
        or _CAROUSEL_SEASON_RE.search(name)
    ):
        return True

    # 3. 上游显式轮播/剧集/电影合集分组（保护省市电视台，避免如「东阳影视生活」误归轮播）
    if not _match_cn_province(name):
        if _CAROUSEL_GROUP_KEYWORD_RE.search(g) or g in ("电影", "电影频道"):
            return True

    return False


def classify_channel(name, group, tvg_id="", urls=None):
    """清晰实用的 11 大中英文分类体系（过滤宗教/购物/解说/小语种，独立特色台，地方台置底）
    分类：央视 / 卫视 / 体育 / 影视 / 港澳台 / 纪录 / 少儿 / 特色 / 国际 / 轮播 / 地方台
    返回 None 表示过滤掉。
    """
    n = name.lower()
    g = (group or "").lower()
    cc = _country_from_tvg_id(tvg_id)

    # ── 过滤宗教、购物、议会、解说台、孤儿台及所有非中英文小语种频道 ──
    if is_drop_channel(name, group) or is_non_zh_en_channel(name, group, tvg_id):
        return None

    # ── 1. 央视（体育类归「体育」，CGTN 纪录/发现之旅归「纪录」）──
    if re.search(r"\bcctv\b|cctv[-\s]?\d|cctv\+|央视|中央电视|\bcgtn\b", n):
        if re.search(r"体育|奥林匹克|足球|篮球|高尔夫|网球|台球|golf|tennis|football|billiard|sport", n):
            return "体育"
        if re.search(r"cgtn\s*纪录|发现之旅", n):
            return "纪录"
        return "央视"

    # ── 2. 港澳台（体育归「体育」，HBO/港台电影台归「影视」）──
    is_hktw = (
        cc in ("hk", "mo", "tw")
        or any(k in n for k in (
            "翡翠台", "明珠台", "本港台", "凤凰卫视", "凤凰中文", "凤凰资讯", "鳳凰",
            "viutv", "viu tv", "hoy tv", "hoytv", "rthk", "港台电视", "港台電視",
            "有线新闻", "有線新聞", "有线财经", "有線財經", "有线体育", "有線體育",
            "香港卫视", "香港衛視", "香港开电视", "香港開電視", "tvbj2", "j2",
            "now新闻", "now新聞", "now财经", "now財經", "now直播", "now direct",
            "now sports", "now体育", "now體育", "now 6",
            "tvb翡翠", "tvb明珠", "无线新闻", "無綫新聞", "无线财经", "無綫財經",
            "星空卫视", "澳视", "澳視", "澳门莲花", "澳門蓮花", "澳门体育", "澳門體育",
            "phoenix chinese", "phoenix info", "phoenix hong kong",
            "台视", "台視", "民视", "民視", "三立", "tvbs", "中天", "东森", "東森",
            "华视", "華視", "中视", "中視", "公视", "公視", "年代",
            "纬来", "緯來", "八大", "客家", "hakka", "原住民", "indigenous", "大立", "dali tv",
            "镜电视", "鏡電視", "寰宇", "壹电视", "壹電視", "非凡新闻", "非凡商業",
            "爱尔达", "愛爾達", "elta", "博斯", "bread tv", "面包台", "eleven sports tw",
        ))
        or bool(re.search(r"\btvb\b(?!s)", n))
        or any(k in g for k in ("香港", "澳门", "澳門", "台湾", "台灣", "港澳台"))
    )
    if is_hktw:
        if re.search(r"体育|體育|运动|運動|sport|博斯|爱尔达|愛爾達|elta", n):
            return "体育"
        if _HKTW_MOVIE_RE.search(name):
            return "影视"
        return "港澳台"

    # ── 3. 特色（全国性行业/数字付费频道，含 CETV-1 / 快乐垂钓 / 四海钓鱼 / 武术世界 / 第一财经 等）──
    if _FEATURE_TITLE_RE.search(name):
        return "特色"

    # ── 4. 卫视（纯正中文省级综合与国内卫星台）──
    if name in _WEISHI_NAMES or any(w in name for w in _WEISHI_NAMES) or re.search(r"卫视$", name):
        return "卫视"

    # ── 4.5 共性轮播前置拦截（防止 YY/虎牙/剧集/单部纪录片/单部动画/电影专题误入体育、少儿、纪录、地方台）──
    if is_carousel_channel(name, group, urls=urls):
        return "轮播"

    # ── 5. 体育（仅正经体育赛事频道：国内置顶 + 英文国际体育）──
    if (cc == "cn" or _has_chinese(name)) and re.search(
        r"体育|足球|篮球|高尔夫|网球|台球|乒羽|赛车|劲爆|五星|爱体育|"
        r"魅力足球|先锋乒羽|睛彩竞技|sport",
        n,
    ):
        return "体育"

    if "sport" in g or re.search(
        r"\bespn\b|\bnfl\b|\bnba\b|\bmlb\b|\bnhl\b|fox\s*sports|nbc\s*sports|cbs\s*sports|"
        r"sky\s*sports|tnt\s*sports|bt\s*sport|premier\s*sports|fubo\s*sports|"
        r"golf\s*channel|tennis\s*channel|\bbein\b|\bdazn\b|eurosport|fightbox|"
        r"trace\s*sports|red\s*bull|real\s*madrid|w-sport|"
        r"\bufc\b|\bwwe\b|\bmma\b|boxing|fight|racing|motor|f1|rally|wrc|nascar|pga\s*tour|"
        r"cricket|rugby|hockey|cycling|football|soccer|tennis|golf|sport|olympic",
        n,
    ):
        return "体育"

    # ── 6. 少儿（仅正经少儿电视频道）──
    if re.search(
        r"哈哈炫动|炫动|睛彩青少|少儿|儿童|动画|卡通|动漫|cartoon|kids|children|junior|animation|boomerang",
        n,
    ) or any(k in g for k in ("kids", "animation", "儿童", "少儿")):
        return "少儿"

    # ── 7. 纪录（中文纪录台置顶，其后接英文纪录台；防止地方新闻台被误标纪录分组）──
    if re.search(
        r"纪录|纪实|求索|地理|人文|美食星球|documentary|discovery|docubox|"
        r"national\s*geographic|history|wild\s*earth|nature|science|curiosity",
        n,
    ) or (
        ("documentary" in g or "纪录" in g) and not _LOCAL_NEWS_GUARD_RE.search(name)
    ):
        return "纪录"

    # ── 8. 影视（正经影视频道：HBO/Cinemax/CHC/港台电影/华数影院剧场/东方影视/欢笑剧场/都市剧场/省级影视）──
    if _is_real_tv_movie_channel(name, group):
        return "影视"

    # ── 9. 国际（纯正英文国际台：CNN / CNA 新加坡新闻 / RT News / BBC 等）──
    if name in ("CNA 新加坡新闻", "新加坡国际", "RT News") or re.search(
        r"\bcnn\b|\bcna\b|\bbbc\b|\bbloomberg\b|\bcnbc\b|\babc\b|\bnbc\b|\bcbs\b|\bsky\s*news\b",
        n,
    ):
        return "国际"

    # ── 11. 地方台（纯正省市地方台，置底）──
    cn_prov = _match_cn_province(name, group)
    if cc == "cn" or cn_prov or _has_chinese(name):
        return "地方台"

    # ── 其余保留的英文频道 -> 国际 ──
    return "国际"


def _local_admin_tier(name):
    """地方台行政级别：0=直辖市/省级/省会及核心市，1=普通地级市/自治州/兵团师，2=县区级"""
    if name.startswith(_PROVINCIAL_OR_CORE_CITY_PREFIXES):
        sub = 0 if name.startswith(_PROVINCE_DIRECT_PREFIXES) else 1
        return (0, sub)
    if name.startswith(_PREFECTURE_CITY_PREFIXES):
        return (1, 0)
    return (2, 0)


def _intra_category_sort_key(group, name):
    """组内排序键：按用户观看体验为 11 个分组精细排序"""
    if group == "央视":
        if name.startswith("CCTV-4K"):
            return (1, 0, 0, name)
        if name.startswith("CCTV-8K"):
            return (1, 1, 0, name)
        m = re.match(r"^CCTV-(\d+)(\+)?", name, re.IGNORECASE)
        if m:
            return (0, int(m.group(1)), 1 if m.group(2) else 0, name)
        if name.startswith("CGTN"):
            return (2, 0, 0, name)
        return (3, 0, 0, name)

    if group == "卫视":
        try:
            return (0, _MAJOR_WEISHI_ORDER.index(name), 0, name)
        except ValueError:
            return (1, 0, 0, name)

    if group == "体育":
        try:
            return (0, _SP_PRIORITY.index(name), 0, name)
        except ValueError:
            if _has_chinese(name):
                return (1, 0, 0, name)
            r_tier, r_name = _intl_sports_rank(name)
            return (2, r_tier, 0, r_name)

    if group == "影视":
        if name in _MOVIE_TIER0_ORDER:
            return (0, _MOVIE_TIER0_ORDER.index(name), 0, name)
        if re.search(r"(?<![a-z0-9])(?:hbo|cinemax|showtime|starz)(?![a-z0-9])", name, re.IGNORECASE):
            return (0, len(_MOVIE_TIER0_ORDER), 0, name)
        if name in _MOVIE_TIER1_ORDER:
            return (1, _MOVIE_TIER1_ORDER.index(name), 0, name)
        if name.upper().startswith("CHC"):
            return (1, len(_MOVIE_TIER1_ORDER), 0, name)
        if name in _MOVIE_TIER2_ORDER:
            return (2, _MOVIE_TIER2_ORDER.index(name), 0, name)
        if name in _MOVIE_TIER3_ORDER:
            return (3, _MOVIE_TIER3_ORDER.index(name), 0, name)
        if re.match(r"^(?:华数|newtv|ihot|百视通)", name, re.IGNORECASE):
            return (3, len(_MOVIE_TIER3_ORDER), 0, name)
        if name in _MOVIE_TIER4_ORDER:
            return (4, _MOVIE_TIER4_ORDER.index(name), 0, name)
        return (4, len(_MOVIE_TIER4_ORDER), 0, name)

    if group == "港澳台":
        if name in _HKTW_PHOENIX_ORDER:
            return (0, _HKTW_PHOENIX_ORDER.index(name), 0, name)
        if name.startswith("凤凰"):
            return (0, len(_HKTW_PHOENIX_ORDER), 0, name)
        if name in _HKTW_HK_ORDER:
            return (1, _HKTW_HK_ORDER.index(name), 0, name)
        if re.search(r"(?<![a-z0-9])tvb(?!s)|翡翠|明珠|香港|无线|無綫|viutv|hoy|有线|now|港台|澳视|澳门", name, re.IGNORECASE):
            return (1, len(_HKTW_HK_ORDER), 0, name)
        if name in _HKTW_TW_ORDER:
            return (2, _HKTW_TW_ORDER.index(name), 0, name)
        return (2, len(_HKTW_TW_ORDER), 0, name)

    if group == "纪录":
        try:
            return (0, _DOC_PRIORITY.index(name), 0, name)
        except ValueError:
            if _has_chinese(name):
                return (1, 0, 0, name)
            return (2, 0, 0, name)

    if group == "少儿":
        if name in _KIDS_TIER0_ORDER:
            return (0, _KIDS_TIER0_ORDER.index(name), 0, name)
        if name in _KIDS_TIER1_ORDER:
            return (1, _KIDS_TIER1_ORDER.index(name), 0, name)
        prov = _match_cn_province(name)
        try:
            p_idx = _LOCAL_PROVINCE_ORDER.index(prov)
        except ValueError:
            p_idx = len(_LOCAL_PROVINCE_ORDER)
        return (2, p_idx, 0, name)

    if group == "特色":
        try:
            return (0, _FEATURE_PRIORITY.index(name), 0, name)
        except ValueError:
            return (1, 0, 0, name)

    if group == "国际":
        if name in _INTL_NEWS_ORDER:
            return (0, _INTL_NEWS_ORDER.index(name), 0, name)
        if _INTL_NICHE_RE.search(name):
            return (2, 0, 0, name)
        return (1, 0, 0, name)

    if group == "轮播":
        if name in _CAROUSEL_DRAMA_SET:
            return (0, _CAROUSEL_DRAMA_ORDER.index(name), 0, name)
        if _CAROUSEL_DRAMA_EXTRA_RE.search(name):
            return (0, len(_CAROUSEL_DRAMA_ORDER), 0, name)
        if name in _CAROUSEL_STAR_ORDER:
            return (1, 0, _CAROUSEL_STAR_ORDER.index(name), name)
        if name in _CAROUSEL_GENRE_ORDER:
            return (1, 1, _CAROUSEL_GENRE_ORDER.index(name), name)
        if name in _CAROUSEL_ANIME_ORDER:
            return (2, 0, _CAROUSEL_ANIME_ORDER.index(name), name)
        if _ANIME_CAROUSEL_RE.search(name):
            return (2, 1, 0, name)
        return (1, 2, 0, name)

    if group == "地方台":
        admin_tier, sub_tier = _local_admin_tier(name)
        prov = _match_cn_province(name)
        try:
            p_idx = _LOCAL_PROVINCE_ORDER.index(prov)
        except ValueError:
            p_idx = len(_LOCAL_PROVINCE_ORDER)
        return (admin_tier, p_idx, sub_tier, name)

    return (0, 0, 0, name)


def sort_channels_by_category(channels, config):
    """先分类再按「分类顺序 + 组内顺序」排序（返回 None 的频道自动过滤）"""
    category_order = {cat: idx for idx, cat in enumerate(config.get("categories", []))}
    default_order = len(category_order)

    filtered = {}
    for channel_name, data in channels.items():
        info = data["info"]
        name = info.get("title", channel_name)
        old_group = info.get("group-title", "")
        tvg_id = info.get("tvg-id", "")
        new_group = classify_channel(name, old_group, tvg_id, urls=data.get("sources"))
        if new_group is None:
            continue
        info["group-title"] = new_group
        filtered[channel_name] = data

    def sort_key(item):
        channel_name, data = item
        group = data["info"].get("group-title", "地方台")
        return (category_order.get(group, default_order), _intra_category_sort_key(group, channel_name))

    return sorted(filtered.items(), key=sort_key)


def normalize_referrer(value):
    """补全 http-referrer 缺失的协议头"""
    value = (value or "").strip()
    if not value:
        return value
    if value.startswith("//"):
        value = "https:" + value
    elif not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", value):
        value = "https://" + value
    if re.match(r"^https?://[^/?#]+$", value):
        value += "/"
    return value


def build_extinf(info):
    """构建标准 EXTINF 行"""
    ordered_keys = ["tvg-id", "tvg-name", "tvg-logo", "group-title"]
    attrs = []
    emitted = set()
    for key in ordered_keys:
        if key in info and info[key]:
            val = str(info[key]).replace('"', "'")
            attrs.append(f'{key}="{val}"')
            emitted.add(key)
    for key, value in info.items():
        if key == "title" or key in emitted or not value:
            continue
        if key == "http-referrer":
            value = normalize_referrer(value)
        val = str(value).replace('"', "'")
        attrs.append(f'{key}="{val}"')

    attrs_str = " ".join(attrs)
    title = info.get("title", "")
    if attrs_str:
        return f"#EXTINF:-1 {attrs_str},{title}"
    return f"#EXTINF:-1,{title}"


def count_m3u_channels(filepath):
    """统计已有 M3U 文件中的唯一频道数（兼容 extburl 与 multi_extinf 两种格式）"""
    if not filepath or not os.path.exists(filepath):
        return 0
    seen = set()
    extinf_count = 0
    try:
        with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line.startswith("#EXTINF"):
                    continue
                extinf_count += 1
                info = parse_extinf(line)
                title = (info.get("title") or info.get("tvg-name") or "").strip()
                if title:
                    seen.add(title)
    except Exception as e:
        logger.warning(f"读取已有 M3U 频道数失败: {filepath}, 错误: {e}")
        return 0
    return len(seen) if seen else extinf_count


def _rejected_m3u_path(output_path):
    if output_path.lower().endswith(".m3u"):
        return output_path[:-4] + ".rejected.m3u"
    return output_path + ".rejected.m3u"


def _write_m3u_atomic(sorted_channels, target_path, cfg):
    backup_format = cfg.get("backup_format", "multi_extinf")
    local_epg_url = (cfg.get("local_epg_url") or "").strip()
    if local_epg_url:
        header = f'#EXTM3U x-tvg-url="{local_epg_url}"\n'
    else:
        epg_urls = cfg.get("epg_urls") or []
        header = f'#EXTM3U x-tvg-url="{",".join(epg_urls)}"\n' if epg_urls else "#EXTM3U\n"

    tmp_path = target_path + ".tmp"
    total_routes = 0
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(header)
        for channel_name, data in sorted_channels:
            info = data["info"]
            sources = data["sources"]
            if not sources:
                continue
            extinf = build_extinf(info)
            if backup_format == "extburl":
                f.write(f"{extinf}\n")
                f.write(f"{sources[0]}\n")
                total_routes += 1
                for backup in sources[1:]:
                    f.write(f"#EXTBURL:{backup}\n")
                    total_routes += 1
            else:
                # multi_extinf：主流播放器（APTV/Tivimate/OTT/Kodi）自动合并同名多线路
                for src_url in sources:
                    f.write(f"{extinf}\n")
                    f.write(f"{src_url}\n")
                    total_routes += 1

    os.replace(tmp_path, target_path)
    return total_routes, backup_format


def generate_m3u(sorted_channels, output_path, config=None, allow_shrink=False, build_epg=True):
    """生成标准 M3U 文件（原子写入 + 防骤降熔断保护 + 自动生成本机聚合 EPG）"""
    logger.info(f"开始生成 M3U 文件: {output_path}")
    cfg = config or {}
    new_count = len(sorted_channels)
    max_drop_ratio = float(cfg.get("shrink_circuit_breaker_ratio", 0.20))

    if not allow_shrink and os.path.exists(output_path):
        old_count = count_m3u_channels(output_path)
        if old_count > 0:
            drop_ratio = (old_count - new_count) / float(old_count)
            if drop_ratio > max_drop_ratio:
                rejected_path = _rejected_m3u_path(output_path)
                total_routes, backup_format = _write_m3u_atomic(sorted_channels, rejected_path, cfg)
                logger.warning(
                    f"触发防骤降熔断：本次有效频道数 {new_count} 较上次 {old_count} 骤降 "
                    f"{drop_ratio * 100:.1f}%（超过阈值 {max_drop_ratio * 100:.0f}%），"
                    f"保留原文件 {output_path} 不覆盖，本次结果（{total_routes} 条线路, 格式: {backup_format}）"
                    f"已另存为 {rejected_path}（如确认预期变更可加 --allow-shrink）"
                )
                return rejected_path

    # 配置了本机聚合 EPG 地址时，在写 M3U 前自动生成最新 epg.xml / epg.xml.gz 并同步 tvg-id
    local_epg_url = (cfg.get("local_epg_url") or "").strip()
    if build_epg and local_epg_url and cfg.get("epg_urls"):
        epg_out_dir = os.path.dirname(os.path.abspath(output_path))
        build_epg_for_channels(
            sorted_channels,
            cfg,
            base_dir=os.path.dirname(os.path.abspath(__file__)),
            output_dir=epg_out_dir,
        )

    total_routes, backup_format = _write_m3u_atomic(sorted_channels, output_path, cfg)
    logger.info(
        f"M3U 文件生成完成: {output_path}, 共 {new_count} 个频道, {total_routes} 条线路 (格式: {backup_format})"
    )
    return output_path


def main():
    parser = argparse.ArgumentParser(description="IPTV 直播源收集、检测与整理工具")
    parser.add_argument("--no-check", action="store_true", help="跳过直播源检测步骤")
    parser.add_argument("--no-epg", action="store_true", help="跳过 EPG 处理")
    parser.add_argument("--allow-shrink", action="store_true", help="允许有效频道数骤降超过 20% 时覆盖正式 M3U")
    parser.add_argument("--from-collected", action="store_true", help="复用已有 collected_sources.json 直接执行 EPG/整理/分组/输出")
    parser.add_argument("--max-channels", type=int, default=0, help="最大处理频道数量（用于测试）")
    args = parser.parse_args()

    start_time = time.time()
    logger.info("开始 IPTV 直播源处理流程")

    try:
        config = load_config()
        logger.info(f"配置加载完成，共 {len(config['sources'])} 个上游源")

        base_dir = os.path.dirname(os.path.abspath(__file__))
        output_dir = os.path.join(base_dir, config["output_dir"])
        os.makedirs(output_dir, exist_ok=True)
        json_output_path = os.path.join(output_dir, "collected_sources.json")

        serializable_results = None

        if args.from_collected:
            logger.info(f"复用已有检测结果: {json_output_path}")
            with open(json_output_path, "r", encoding="utf-8") as f:
                serializable_results = json.load(f)
        else:
            # 收集直播源
            collector = IPTVSourceCollector(config)
            source_files = collector.collect()
            logger.info(f"直播源收集完成，共 {len(source_files)} 个文件")

            # 解析并按规范化频道名提前聚合（在检测前合并同类频道并去重）
            compiled_map = _compile_name_map(config)
            all_channels = {}
            for filepath in source_files:
                channels = parse_m3u_file(filepath, config, compiled_map)
                for key, (info, urls) in channels.items():
                    norm_title = info["title"]
                    if key in all_channels:
                        all_channels[key][0] = _merge_channel_info(all_channels[key][0], info, norm_title)
                        existing_set = set(all_channels[key][1])
                        for u in urls:
                            if u not in existing_set:
                                all_channels[key][1].append(u)
                                existing_set.add(u)
                    else:
                        all_channels[key] = [info, list(urls)]

                if args.max_channels > 0 and len(all_channels) >= args.max_channels:
                    logger.info(f"达到最大频道数限制 ({args.max_channels})，停止收集")
                    break

            if args.max_channels > 0 and len(all_channels) > args.max_channels:
                all_channels = dict(list(all_channels.items())[: args.max_channels])

            total_urls = sum(len(urls) for _, urls in all_channels.values())
            logger.info(f"规范化聚合完成：共 {len(all_channels)} 个频道，{total_urls} 条源引用")

            if not args.no_check:
                state_path = os.path.join(base_dir, "data", "state.json")
                try:
                    with open(state_path, encoding="utf-8") as f:
                        state_data = json.load(f)
                except Exception:
                    state_data = {}

                state_data["round"] = int(state_data.get("round", 0)) + 1
                checker = IPTVSourceChecker(
                    config,
                    state_data.get("sources", {}),
                    state_data["round"],
                    max_sources_fn=lambda info: max_sources_for_channel(info, config),
                )
                check_results = checker.check(all_channels)

                # 清理超过 30 天未见的僵尸 URL，防止 state.json 无限膨胀
                now_ts = time.time()
                pruned_state = {
                    u: st for u, st in checker.state.items()
                    if (now_ts - float(st.get("ts", now_ts))) < 30 * 86400
                }
                try:
                    state_data["sources"] = pruned_state
                    tmp_state = state_path + ".tmp"
                    with open(tmp_state, "w", encoding="utf-8") as f:
                        json.dump(state_data, f, ensure_ascii=False)
                    os.replace(tmp_state, state_path)
                except Exception as e:
                    logger.warning(f"状态保存失败: {e}")

                # 保存完整 JSON 检测结果
                serializable_results = {}
                for channel_id, result in check_results.items():
                    serializable_results[channel_id] = {
                        "info": result["info"],
                        "sources": [
                            {
                                "url": url,
                                "valid": valid,
                                "latency": round(latency, 3) if latency != float("inf") else -1,
                                "height": (quality or {}).get("height", 0),
                                "width": (quality or {}).get("width", 0),
                                "bitrate": (quality or {}).get("bitrate", 0),
                                "has_audio": (quality or {}).get("has_audio", True),
                                "fps": (quality or {}).get("fps", 0.0),
                                "streak": (quality or {}).get("streak", 0),
                            }
                            for url, valid, latency, quality in result["sources"]
                        ],
                    }

                tmp_json = json_output_path + ".tmp"
                with open(tmp_json, "w", encoding="utf-8") as f:
                    json.dump(serializable_results, f, ensure_ascii=False, indent=2)
                os.replace(tmp_json, json_output_path)
                logger.info(f"JSON 格式检测结果已保存到: {json_output_path}")
            else:
                logger.info("跳过直播源检测步骤")

        if serializable_results is not None:
            channels_by_name = organize_channels(serializable_results, config)

            # 未配置 local_epg_url 时沿用旧版外网 EPG 匹配流程；配置了 local_epg_url 时由 generate_m3u 统一构建本机 EPG 并同步 tvg-id
            if not args.no_epg and not (config.get("local_epg_url") or "").strip():
                epg_data = download_and_parse_epg(config, base_dir=base_dir)
                channels_by_name = match_channels_with_epg(channels_by_name, epg_data, config)

            sorted_channels = sort_channels_by_category(channels_by_name, config)

            output_file = config.get("output_file", "iptv_collection.m3u")
            output_path = os.path.join(output_dir, output_file)
            generate_m3u(
                sorted_channels,
                output_path,
                config,
                allow_shrink=args.allow_shrink,
                build_epg=(not args.no_epg),
            )

        end_time = time.time()
        logger.info(f"IPTV 直播源处理完成，总耗时: {end_time - start_time:.2f} 秒")

    except Exception as e:
        logger.error(f"程序运行出错: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
