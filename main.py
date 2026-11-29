#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import gzip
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

        if is_junk_channel(raw_title, raw_group):
            continue

        urls = [
            u for u in clean_stream_urls(url_line)
            if not any(ex in u.lower() for ex in excluded)
        ]
        if not urls:
            continue

        norm_title = normalize_channel_name(raw_title, config or {}, compiled_map)
        if not norm_title or is_junk_channel(norm_title, raw_group):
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


def download_and_parse_epg(config):
    """下载并解析 EPG 数据"""
    if "epg_urls" not in config or not config["epg_urls"]:
        logger.info("未配置 EPG URL，跳过 EPG 处理")
        return {}

    logger.info("开始下载和解析 EPG 数据")
    epg_data = {}

    for epg_url in config["epg_urls"]:
        logger.info(f"下载 EPG: {epg_url}")
        try:
            response = requests.get(epg_url, timeout=120)
            if response.status_code != 200:
                logger.error(f"下载 EPG 失败，状态码: {response.status_code}")
                continue
            content = gzip.decompress(response.content) if epg_url.endswith(".gz") else response.content
            root = ET.fromstring(content)
            cnt = 0
            for channel in root.findall(".//channel"):
                cid = channel.get("id")
                if not cid:
                    continue
                cnt += 1
                display_name = channel.find(".//display-name")
                name = display_name.text if display_name is not None else ""
                icon = channel.find(".//icon")
                icon_url = icon.get("src") if icon is not None else ""
                if cid not in epg_data:
                    epg_data[cid] = {"id": cid, "name": name, "icon": icon_url}
                elif not epg_data[cid]["icon"] and icon_url:
                    epg_data[cid]["icon"] = icon_url
            logger.info(f"从 {epg_url} 解析出 {cnt} 个频道信息")
        except Exception as e:
            logger.error(f"处理 EPG 出错: {e}")

    logger.info(f"EPG 数据解析完成，共收集 {len(epg_data)} 个频道信息")
    return epg_data


def match_channels_with_epg(sources_data, epg_data, config):
    """将频道与 EPG 数据匹配，补充 tvg-id 与台标"""
    if not epg_data:
        return sources_data

    logger.info("开始匹配频道与 EPG 数据")

    def simplify_name(name):
        if not name:
            return ""
        return re.sub(r"[^\w\u4e00-\u9fff]", "", name.lower())

    epg_index = {}
    for epg_id, data in epg_data.items():
        simple_name = simplify_name(data["name"])
        if simple_name and simple_name not in epg_index:
            epg_index[simple_name] = epg_id

    matched_count = 0
    for channel_id, data in sources_data.items():
        info = data["info"]
        title = info.get("title", "")

        if channel_id in epg_data:
            info["tvg-id"] = epg_data[channel_id]["id"]
            if not info.get("tvg-logo") and epg_data[channel_id]["icon"]:
                info["tvg-logo"] = epg_data[channel_id]["icon"]
            matched_count += 1
            continue

        simple_title = simplify_name(title)
        if simple_title in epg_index:
            epg_id = epg_index[simple_title]
            info["tvg-id"] = epg_data[epg_id]["id"]
            if not info.get("tvg-logo") and epg_data[epg_id]["icon"]:
                info["tvg-logo"] = epg_data[epg_id]["icon"]
            matched_count += 1

    logger.info(f"频道与 EPG 匹配完成，成功匹配 {matched_count} 个频道")
    return sources_data


def should_exclude_channel(info, url, config):
    """检查是否应该排除某个频道或源"""
    low_url = url.lower()
    for excluded_source in config.get("excluded_sources", []):
        if excluded_source.lower() in low_url:
            return True
    if is_junk_channel(info.get("title", ""), info.get("group-title", "")):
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


def organize_channels(sources_data, config):
    """整理频道：先按规范名称聚合全部有效源，再按画质+稳定性+延迟选出不同主机的 Top N"""
    logger.info("开始整理频道...")
    lat_thr = float(config.get("latency_threshold", 4.0))
    max_src = int(config.get("max_sources_per_channel", 2))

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

    # 第二步：对每个频道排序并按不同主机选出最多 max_src 个源
    channels_by_name = {}
    for title, entry in grouped.items():
        sorted_srcs = sorted(entry["candidates"].values(), key=lambda x: _source_rank_key(x, lat_thr))
        best_sources = []
        seen_hosts = set()
        for rec in sorted_srcs:
            host = _source_host(rec["url"])
            if host in seen_hosts:
                continue
            seen_hosts.add(host)
            best_sources.append(rec)
            if len(best_sources) >= max_src:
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
    "上海": ["上海", "东方财经", "东方影视", "五星体育", "第一财经", "哈哈炫动", "纪实人文", "都市频道-上海", "新闻综合-上海"],
    "天津": ["天津", "TJTV"],
    "重庆": ["重庆", "渝"],
    "广东": [
        "广东", "广州", "深圳", "东莞", "佛山", "珠海", "汕头", "湛江", "中山", "惠州",
        "江门", "肇庆", "茂名", "韶关", "梅州", "潮州", "揭阳", "清远", "阳江", "云浮",
        "河源", "汕尾", "珠江", "岭南", "南方", "嘉佳",
    ],
    "浙江": [
        "浙江", "杭州", "宁波", "温州", "嘉兴", "湖州", "绍兴", "金华", "衢州",
        "舟山", "台州", "丽水", "余姚", "慈溪", "义乌", "诸暨", "瑞安", "乐清",
        "缙云", "新昌", "兰溪", "象山", "武义", "永嘉", "苍南", "平湖", "海宁",
        "上虞", "萧山", "余杭", "衢江", "开化", "云和", "庆元", "龙泉", "龙游",
        "普陀", "嵊州", "临海", "文成", "中国蓝", "钱江",
    ],
    "江苏": [
        "江苏", "南京", "苏州", "无锡", "常州", "南通", "镇江", "扬州", "淮安",
        "连云港", "盐城", "宿迁", "泰州", "徐州", "新沂", "武进", "溧水", "靖江", "优漫",
    ],
    "湖南": [
        "湖南", "长沙", "株洲", "湘潭", "衡阳", "邵阳", "岳阳", "常德", "张家界",
        "益阳", "郴州", "永州", "怀化", "娄底", "湘西", "金鹰", "潇湘", "芒果",
    ],
    "湖北": [
        "湖北", "武汉", "黄石", "十堰", "荆州", "荆门", "宜昌", "鄂州", "孝感",
        "黄冈", "咸宁", "随州", "恩施", "仙桃", "潜江", "天门", "神农架", "江夏", "垄上",
    ],
    "四川": [
        "四川", "成都", "绵阳", "德阳", "广元", "遂宁", "内江", "乐山", "南充",
        "眉山", "宜宾", "广安", "达州", "雅安", "巴中", "资阳", "阿坝", "甘孜",
        "凉山", "叙州", "蓬安", "旺苍", "南部", "松潘", "黑水", "汶川", "泸州",
    ],
    "山东": [
        "山东", "济南", "青岛", "淄博", "枣庄", "东营", "烟台", "潍坊", "济宁",
        "泰安", "威海", "日照", "莱芜", "临沂", "德州", "聊城", "滨州", "菏泽", "齐鲁",
    ],
    "河南": [
        "河南", "郑州", "开封", "洛阳", "平顶山", "安阳", "鹤壁", "新乡", "焦作",
        "濮阳", "许昌", "漯河", "三门峡", "南阳", "商丘", "信阳", "周口", "驻马店",
        "沁阳", "泌阳", "郸城", "梨园", "文物宝库", "武术世界", "欢腾购物",
    ],
    "河北": [
        "河北", "石家庄", "唐山", "秦皇岛", "邯郸", "邢台", "保定", "张家口",
        "承德", "沧州", "廊坊", "衡水", "双滦", "涉县", "涞水", "清苑", "青县", "滦平",
    ],
    "山西": ["山西", "太原", "大同", "朔州", "忻州", "阳泉", "长治", "晋城", "晋中", "运城", "临汾", "吕梁", "太谷", "武乡"],
    "陕西": ["陕西", "西安", "铜川", "宝鸡", "咸阳", "渭南", "延安", "汉中", "榆林", "安康", "商洛", "秦腔"],
    "辽宁": ["辽宁", "沈阳", "大连", "鞍山", "抚顺", "本溪", "丹东", "锦州", "营口", "阜新", "辽阳", "盘锦", "铁岭", "朝阳", "葫芦岛"],
    "吉林": ["吉林", "长春", "四平", "辽源", "通化", "松原", "白城", "延边", "白山", "农安", "舒兰", "辉南", "珲春"],
    "黑龙江": ["黑龙江", "哈尔滨", "齐齐哈尔", "牡丹江", "佳木斯", "大庆", "鸡西", "鹤岗", "双鸭山", "伊春", "七台河", "黑河", "绥化", "大兴安岭"],
    "安徽": ["安徽", "合肥", "芜湖", "蚌埠", "淮南", "马鞍山", "淮北", "铜陵", "安庆", "黄山", "滁州", "阜阳", "宿州", "巢湖", "六安", "亳州", "池州", "宣城", "固镇"],
    "福建": ["福建", "福州", "厦门", "莆田", "三明", "泉州", "漳州", "南平", "龙岩", "宁德", "海峡"],
    "江西": ["江西", "南昌", "景德镇", "萍乡", "九江", "新余", "鹰潭", "赣州", "吉安", "宜春", "抚州", "上饶"],
    "广西": ["广西", "南宁", "柳州", "桂林", "梧州", "北海", "防城港", "钦州", "贵港", "玉林", "百色", "贺州", "河池", "来宾", "崇左", "灌阳"],
    "云南": ["云南", "昆明", "曲靖", "玉溪", "保山", "昭通", "丽江", "普洱", "临沧", "楚雄", "红河", "文山", "西双版纳", "大理", "德宏", "怒江", "迪庆"],
    "贵州": ["贵州", "贵阳", "六盘水", "遵义", "安顺", "毕节", "铜仁", "黔西南", "黔东南", "黔南"],
    "甘肃": ["甘肃", "兰州", "嘉峪关", "金昌", "白银", "天水", "武威", "张掖", "平凉", "酒泉", "庆阳", "定西", "陇南", "临夏", "甘南"],
    "新疆": ["新疆", "乌鲁木齐", "克拉玛依", "吐鲁番", "哈密", "和田", "阿克苏", "喀什", "伊犁", "塔城", "阿勒泰", "博尔塔拉", "昌吉", "巴音郭楞", "克孜勒苏", "兵团"],
    "西藏": ["西藏", "拉萨", "昌都", "山南", "日喀则", "那曲", "阿里", "林芝"],
    "青海": ["青海", "西宁", "海东", "海北", "黄南", "果洛", "玉树", "海西"],
    "宁夏": ["宁夏", "银川", "石嘴山", "吴忠", "固原", "中卫"],
    "内蒙古": ["内蒙古", "呼和浩特", "包头", "乌海", "赤峰", "通辽", "鄂尔多斯", "呼伦贝尔", "巴彦淖尔", "乌兰察布", "兴安", "锡林郭勒", "阿拉善"],
    "海南": ["海南", "海口", "三亚", "三沙", "儋州"],
}

_WEISHI_NAMES = {
    "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "深圳卫视",
    "广东卫视", "安徽卫视", "山东卫视", "四川卫视", "重庆卫视", "辽宁卫视",
    "黑龙江卫视", "吉林卫视", "河南卫视", "湖北卫视", "河北卫视", "山西卫视",
    "贵州卫视", "云南卫视", "广西卫视", "新疆卫视", "西藏卫视", "宁夏卫视",
    "内蒙古卫视", "青海卫视", "甘肃卫视", "陕西卫视", "江西卫视", "东南卫视",
    "福建卫视", "海峡卫视", "海南卫视", "天津卫视", "大湾区卫视", "兵团卫视",
    "三沙卫视", "延边卫视", "厦门卫视", "农林卫视", "康巴卫视", "安多卫视",
    "旅游卫视", "CETV-1", "CETV-2", "CETV-4",
}

_MAJOR_WEISHI_ORDER = [
    "湖南卫视", "浙江卫视", "江苏卫视", "东方卫视", "北京卫视", "广东卫视", "深圳卫视",
    "山东卫视", "安徽卫视", "湖北卫视", "四川卫视", "河南卫视", "河北卫视", "重庆卫视",
    "天津卫视", "辽宁卫视", "黑龙江卫视", "吉林卫视", "东南卫视", "江西卫视", "广西卫视",
    "云南卫视", "贵州卫视", "山西卫视", "陕西卫视", "甘肃卫视", "青海卫视", "宁夏卫视",
    "内蒙古卫视", "新疆卫视", "西藏卫视", "海南卫视", "大湾区卫视",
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

_DROP_CHANNEL_RE = re.compile(
    r"supreme\s*master|church|bible|jesus|christ|muslim|islam|prayer|worship|"
    r"good\s*tv|god\s*tv|\bewtn\b|\btbn\b|daystar|hope\s*channel|3abn|"
    r"宗教|佛教|唯心|大爱|大愛|好消息|人间卫视|人間衛視|beautiful\s*life|"
    r"购物|購物|家有购物|优购物|央广购物|快乐购|风尚购物|欢腾购物|teleshopping|\bqvc\b|\bhsn\b|\bshop\b",
    re.IGNORECASE,
)


def _country_from_tvg_id(tvg_id):
    if not tvg_id:
        return ""
    m = re.search(r"\.([a-z]{2})(?:@|$)", tvg_id.lower())
    return m.group(1) if m else ""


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


def classify_channel(name, group, tvg_id=""):
    """精简清晰的 11 大分类体系（利用 tvg-id 国家码 + 拼音地名，杜绝中国地方台误分国际；过滤宗教/购物台）
    分类：央视 / 体育 · 国内 / 体育 · 国际 / 卫视 / 港澳台 / 影视 / 纪录 / 少儿 / 地方台 / 日韩 / 国际
    返回 None 表示过滤掉。
    """
    n = name.lower()
    g = (group or "").lower()
    cc = _country_from_tvg_id(tvg_id)

    # ── 过滤宗教、购物、议会等低价值频道 ──
    if any(k in g for k in ("religious", "shop", "legislative", "购物", "宗教")) or _DROP_CHANNEL_RE.search(name):
        return None

    # ── 1. 央视（体育类 CCTV 归入 体育 · 国内）──
    if re.search(r"\bcctv\b|cctv[-\s]?\d|cctv\+|央视|中央电视|\bcgtn\b", n):
        if re.search(r"体育|奥林匹克|足球|篮球|高尔夫|网球|台球|golf|tennis|football|billiard|sport", n):
            return "体育 · 国内"
        return "央视"

    # ── 2. 港澳台判断（含 tvg-id .hk/.mo/.tw + 中英文台名，体育归入 体育 · 国内）──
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
            return "体育 · 国内"
        return "港澳台"

    # ── 3. 卫视（含 CETV-1~4）──
    if name in _WEISHI_NAMES or any(w in name for w in _WEISHI_NAMES) or re.match(r"^cetv[-\s]?\d", n) or (
        re.search(r"卫视$", name)
    ):
        return "卫视"

    # ── 4. 体育 · 国内（国内各省市及专项体育台）──
    if (cc == "cn" or re.search(r"[一-鿿]", name)) and re.search(
        r"体育|足球|篮球|高尔夫|网球|台球|乒羽|围棋|垂钓|钓鱼|赛车|武术|劲爆|五星|爱体育|快乐垂钓|四海钓鱼|天元围棋|魅力足球|先锋乒羽|sport",
        n,
    ):
        return "体育 · 国内"

    # ── 5. 体育 · 国际（全球全部体育台）──
    if "sport" in g or re.search(
        r"\bespn\b|\bnfl\b|\bnba\b|\bmlb\b|\bnhl\b|fox\s*sports|nbc\s*sports|cbs\s*sports|"
        r"sky\s*sports|tnt\s*sports|bt\s*sport|premier\s*sports|fubo\s*sports|"
        r"golf\s*channel|tennis\s*channel|\bbein\b|\bdazn\b|eurosport|arena\s*sport|arena\s*\d|"
        r"5live|5gold|5max|5plus|5stars|5sport|a\s*spor\b|trace\s*sports|red\s*bull|"
        r"\bufc\b|\bwwe\b|\bmma\b|boxing|fight|racing|motor|f1|rally|wrc|nascar|pga\s*tour|"
        r"cricket|rugby|hockey|cycling|football|soccer|tennis|golf|sport|deporte|calcio|olympic",
        n,
    ):
        return "体育 · 国际"

    # ── 6. 纪录 / 少儿 / 影视（国内外内容向频道）──
    if re.search(r"纪录|纪实|求索|地理|人文|documentary|discovery|national\s*geographic|history|wild\s*earth|nature|science|curiosity", n) or "documentary" in g:
        return "纪录"
    if re.search(r"少儿|儿童|动画|卡通|动漫|cartoon|kids|children|junior|animation|boomerang", n) or any(k in g for k in ("kids", "animation", "儿童", "少儿")):
        return "少儿"
    if re.search(r"newtv|ihot|剧场|影院|电影|影视|电视剧|movie|cinema|film", n) or any(k in g for k in ("movies", "电影", "影视", "电视剧", "newtv")):
        return "影视"

    # ── 7. 中国大陆地方台（用 tvg-id=.cn + 中文字符 + 拼音地名兜底，绝不漏进国际！）──
    cn_prov = _match_cn_province(name, group)
    if cc == "cn" or cn_prov or re.search(r"[一-鿿]", name):
        return "地方台"

    # ── 8. 日韩 ──
    if (
        cc in ("jp", "kr")
        or re.search(r"\b(nhk|fuji\s*tv|tbs\s*japan|tv\s*tokyo|tv\s*asahi|nippon\s*tv|abema|weathernews|kbs|mbc|sbs|jtbc|arirang|ytn|ebs|tvn|mbn|yonhap)\b", n)
        or any(k in g for k in ("日本", "韩国"))
    ):
        return "日韩"

    # ── 9. 国际（欧美、新加坡等其余海外正规台）──
    return "国际"


def _intra_category_sort_key(group, name):
    """组内排序键：央视 1..17、体育国内核心优先、卫视主流优先、地方台按省份归拢"""
    if group == "央视":
        m = re.match(r"^CCTV-(\d+)(\+)?", name, re.IGNORECASE)
        if m:
            return (0, int(m.group(1)), 1 if m.group(2) else 0, name)
        if name.startswith("CCTV-4K"):
            return (1, 0, 0, name)
        if name.startswith("CCTV-8K"):
            return (1, 1, 0, name)
        if name.startswith("CGTN"):
            return (2, 0, 0, name)
        return (3, 0, 0, name)

    if group == "体育 · 国内":
        sp_priority = [
            "CCTV-5 体育", "CCTV-5+ 体育赛事", "CCTV-16 奥林匹克",
            "CCTV 风云足球", "CCTV 高尔夫·网球", "CCTV 台球",
            "五星体育", "广东体育", "北京体育休闲", "天津体育",
            "山东体育", "江苏体育休闲", "陕西体育休闲", "劲爆体育",
            "魅力足球", "纬来体育", "爱尔达体育1台", "爱尔达体育2台", "爱尔达体育3台",
        ]
        try:
            return (0, sp_priority.index(name), 0, name)
        except ValueError:
            return (1, 0, 0, name)

    if group == "卫视":
        try:
            return (0, _MAJOR_WEISHI_ORDER.index(name), 0, name)
        except ValueError:
            return (1, 0, 0, name)

    if group == "地方台":
        prov = _match_cn_province(name)
        try:
            p_idx = _PROVINCE_ORDER.index(prov)
        except ValueError:
            p_idx = len(_PROVINCE_ORDER)
        return (p_idx, 0, 0, name)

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
        new_group = classify_channel(name, old_group, tvg_id)
        if new_group is None:
            continue
        info["group-title"] = new_group
        filtered[channel_name] = data

    def sort_key(item):
        channel_name, data = item
        group = data["info"].get("group-title", "国际")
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


def generate_m3u(sorted_channels, output_path, config=None):
    """生成标准 M3U 文件（原子写入，默认同名多条 EXTINF 兼容全部主流播放器）"""
    logger.info(f"开始生成 M3U 文件: {output_path}")
    cfg = config or {}
    backup_format = cfg.get("backup_format", "multi_extinf")
    epg_urls = cfg.get("epg_urls") or []
    header = f'#EXTM3U x-tvg-url="{",".join(epg_urls)}"\n' if epg_urls else "#EXTM3U\n"

    tmp_path = output_path + ".tmp"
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

    os.replace(tmp_path, output_path)
    logger.info(
        f"M3U 文件生成完成: {output_path}, 共 {len(sorted_channels)} 个频道, {total_routes} 条线路 (格式: {backup_format})"
    )
    return output_path


def main():
    parser = argparse.ArgumentParser(description="IPTV 直播源收集、检测与整理工具")
    parser.add_argument("--no-check", action="store_true", help="跳过直播源检测步骤")
    parser.add_argument("--no-epg", action="store_true", help="跳过 EPG 处理")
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
            checker = IPTVSourceChecker(config, state_data.get("sources", {}), state_data["round"])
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
            json_output_path = os.path.join(output_dir, "collected_sources.json")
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

            if not args.no_epg:
                epg_data = download_and_parse_epg(config)
                serializable_results = match_channels_with_epg(serializable_results, epg_data, config)

            channels_by_name = organize_channels(serializable_results, config)
            sorted_channels = sort_channels_by_category(channels_by_name, config)

            output_file = config.get("output_file", "iptv_collection.m3u")
            output_path = os.path.join(output_dir, output_file)
            generate_m3u(sorted_channels, output_path, config)
        else:
            logger.info("跳过直播源检测步骤")

        end_time = time.time()
        logger.info(f"IPTV 直播源处理完成，总耗时: {end_time - start_time:.2f} 秒")

    except Exception as e:
        logger.error(f"程序运行出错: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
