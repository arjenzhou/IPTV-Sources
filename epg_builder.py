#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
本机局域网聚合 EPG 构建模块（同时适配安卓电视「酷9」与苹果端「APTV」）

功能：
1. 并发拉取多地区免费 XMLTV 源（支持 .xml / .xml.gz），本地短周期缓存 + 失败自动降级复用旧缓存。
2. 针对当前 M3U 频道列表做繁简统一 + 规范化 + 别名映射，跨源（含单源内多通道）择优选取
   「覆盖当前时刻且今日/明日节目最完整」的单一最优源，避免同一频道叠加多源产生时间轴冲突。
3. 仅保留匹配到当前 M3U 的频道与合理时间窗口（昨天 18:00 至未来 3 天）内的节目单，大幅瘦身。
4. 输出规范且唯一的 <channel id="...">（与 M3U tvg-id 100% 一致）及多条 <display-name>，
   确保 APTV（按 tvg-id）与酷9（按 tvg-name / 频道名 / tvg-id）均可精准命中。
5. 原子写入 data/output/epg.xml 与 data/output/epg.xml.gz；全部上游源失败时保留已有文件不覆盖。
6. 独立运行时（python3 epg_builder.py [--force]）可安全同步刷新 M3U 中的 tvg-id 与单地址 x-tvg-url。
"""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import datetime
import fcntl
import gzip
import hashlib
import io
import json
import logging
import os
import re
import sys
import time
from urllib.parse import urlparse
import xml.etree.ElementTree as ET

import requests

logger = logging.getLogger("IPTV-EPG")

CST_TZ = datetime.timezone(datetime.timedelta(hours=8))

_EPG_TRANSIENT_ERRORS = (
    requests.exceptions.SSLError,
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
)

# 繁简转换表（覆盖港台及海外中文 EPG 常见广播/频道/地名用字，零外部依赖）
_T2S_PAIRS = (
    "亞亚", "倫伦", "偵侦", "價价", "優优", "兒儿", "創创", "劇剧", "動动", "區区",
    "嘆叹", "國国", "園园", "報报", "場场", "塢坞", "夢梦", "娛娱", "學学", "實实",
    "寵宠", "寶宝", "島岛", "峽峡", "廠厂", "廣广", "廳厅", "強强", "愛爱", "戲戏",
    "戶户", "搖摇", "數数", "時时", "會会", "東东", "業业", "極极", "樂乐", "檔档",
    "歐欧", "歡欢", "歷历", "溫温", "測测", "滾滚", "瀾澜", "灣湾", "無无", "爾尔",
    "獎奖", "獻献", "環环", "電电", "畫画", "當当", "節节", "粵粤", "紀纪", "紅红",
    "納纳", "絡络", "經经", "綜综", "綫线", "網网", "線线", "緝缉", "緯纬", "總总",
    "聖圣", "聞闻", "聯联", "聲声", "興兴", "華华", "萊莱", "藝艺", "蘇苏", "術术",
    "衛卫", "裝装", "視视", "親亲", "訊讯", "記记", "試试", "話话", "語语", "誠诚",
    "識识", "豔艳", "豬猪", "貓猫", "財财", "費费", "資资", "質质", "購购", "賽赛",
    "車车", "軍军", "遊游", "運运", "達达", "選选", "鉅巨", "錄录", "鏡镜", "門门",
    "間间", "際际", "雲云", "靂雳", "韓韩", "頻频", "風风", "養养", "馬马", "驚惊",
    "體体", "鳳凤", "麗丽", "麥麦", "黃黄", "點点", "龍龙", "臺台", "來来", "漢汉",
    "雙双", "傳传", "鐵铁", "標标", "醫医", "療疗", "機机", "關关", "邊边", "鄉乡",
    "農农", "遼辽", "寧宁", "陝陕", "慶庆", "濟济", "陽阳", "陰阴", "濱滨", "瀋沈",
    "鄭郑", "揚扬", "紹绍", "義义", "烏乌", "蘭兰", "銀银", "肅肃", "貴贵", "廈厦",
    "閩闽", "贛赣", "晉晋", "魯鲁", "採采", "書书", "讀读", "說说", "講讲", "談谈",
    "議议", "評评", "論论", "調调", "謝谢", "證证", "變变", "讓让", "開开", "閉闭",
    "問问", "閃闪", "閱阅", "閣阁", "隊队", "陸陆", "陳陈", "險险", "隨随", "隱隐",
    "難难", "雜杂", "離离", "霧雾", "頭头", "題题", "顏颜", "類类", "願愿", "顧顾",
    "飛飞", "飯饭", "飲饮", "館馆", "魚鱼", "鳥鸟", "鳴鸣", "鴨鸭", "鷹鹰", "齊齐",
    "齒齿",
)
_T2S_TRANS = str.maketrans(
    "".join(p[0] for p in _T2S_PAIRS),
    "".join(p[1] for p in _T2S_PAIRS),
)

_FULLWIDTH_TRANS = str.maketrans(
    "０１２３４５６７８９ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺ"
    "ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ－＋（）　",
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "abcdefghijklmnopqrstuvwxyz-+() ",
)

_XML_ILLEGAL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_XMLTV_TIME_RE = re.compile(
    r"^(\d{8,14})\s*([+-]\d{2}:?\d{2}|Z|UTC)?$",
    re.IGNORECASE,
)
_CHINESE_RE = re.compile(r"[\u4e00-\u9fff]")

# 自动时区漂移检测锚点正则：匹配标题中自带整点播报时刻的新闻节目（如 1400整點新聞 / 16整點新聞 / News On The Hour 1500）
_ANCHOR_XINWEN_RE = re.compile(r"^(?:转播中央台[《「]?)?新闻联播[》」]?$")
_ANCHOR_630_RE = re.compile(r"(?:六[点點]半新[闻聞]|News\s+At\s+18:30)", re.IGNORECASE)
_ANCHOR_HOUR_TITLE_RES = (
    re.compile(r"(?<!\d)(0[6-9]|1\d|2[0-3])00\s*(?:整[点點])?新[闻聞]"),
    re.compile(r"(?<!\d)(0[6-9]|1\d|2[0-3])\s*整[点點]新[闻聞]"),
    re.compile(r"News\s+On\s+The\s+Hour\s+(0[6-9]|1\d|2[0-3])00\b", re.IGNORECASE),
)

# 频道别名映射：键为 M3U 规范化后的频道名，值为按优先级排列的 EPG 别名列表
EPG_CHANNEL_ALIASES = {
    # 港澳台 & 影视
    "凤凰卫视中文台": ["凤凰中文", "凤凰卫视中文", "Phoenix Chinese Channel"],
    "凤凰卫视资讯台": ["凤凰资讯", "凤凰卫视资讯", "Phoenix InfoNews", "Phoenix InfoNews Channel", "Phoenix Info News"],
    "凤凰卫视香港台": ["凤凰香港", "凤凰卫视香港", "Phoenix Hong Kong Channel"],
    "翡翠台": ["TVB Jade", "TVB翡翠台", "Jade"],
    "明珠台": ["TVB Pearl", "TVB明珠台", "Pearl"],
    "TVBPlus": ["TVB Plus"],
    "TVB J2": ["TVBJ2", "J2"],
    "无线新闻": ["无线新闻台", "无线卫星新闻台", "TVB News Channel", "TVB News"],
    "TVB星河": ["TVB Xing He"],
    "ViuTV": ["ViuTV"],
    "TVBS新闻台": ["TVBS新闻", "TVBS News"],
    "TVBS亚洲台": ["TVBS亚洲", "TVBS Asia"],
    "中天新闻台": ["中天新闻"],
    "中天娱乐台": ["中天娱乐"],
    "东森超视": ["超视"],
    "东森电影台": ["东森电影"],
    "东森洋片台": ["东森洋片"],
    "东森综合台": ["东森综合"],
    "纬来电影台": ["纬来电影"],
    "纬来精彩台": ["纬来精采", "纬来精采台"],
    "台视": ["台视主频"],
    "台视新闻台": ["台视新闻"],
    "中视": ["中视主频"],
    "中视经典": ["中视经典台"],
    "中视菁采台": ["中视菁采"],
    "民视": ["民视无线台"],
    "民视新闻台": ["民视新闻"],
    "公视": ["公共电视"],
    "三立戏剧": ["三立戏剧台"],
    "HBO": ["HBO", "HBO East"],
    "HBO强档巨献": ["HBO强档巨献", "HBO Hits"],
    # 国内影视 / 数字付费 / 央视扩展
    "CHC影迷电影": ["CHC影迷电影", "CHC高清电影"],
    "CHC家庭影院": ["CHC家庭影院", "CHC家庭电影"],
    "CHC动作电影": ["CHC动作电影"],
    "东方影视": ["上视东方影视"],
    "CCTV 发现之旅": ["发现之旅"],
    "CCTV 老故事": ["老故事"],
    "CCTV 卫生健康": ["卫生健康"],
    "CCTV 电视指南": ["电视指南"],
    "CCTV 高尔夫·网球": ["高尔夫网球", "CCTV高尔夫网球"],
    "CCTV 台球": ["央视台球", "CCTV台球"],
    "CCTV 怀旧剧场": ["CCTV怀旧剧场", "怀旧剧场"],
    "CCTV 第一剧场": ["CCTV第一剧场", "第一剧场"],
    "CCTV 风云剧场": ["CCTV风云剧场", "风云剧场"],
    "CCTV 风云足球": ["CCTV风云足球", "风云足球"],
    "CCTV 风云音乐": ["CCTV风云音乐", "风云音乐"],
    "CCTV 世界地理": ["CCTV世界地理", "世界地理"],
    "CCTV 兵器科技": ["CCTV兵器科技", "兵器科技"],
    "CCTV 女性时尚": ["CCTV女性时尚", "女性时尚"],
    "CCTV 文化精品": ["CCTV文化精品", "文化精品"],
    "CGTN": ["CGTN", "CGTN英语", "CGTN英文", "CGTN(中国环球电视网)英语频道"],
    "CGTN 纪录": ["CGTN纪录", "CGTNDocumentary", "CGTN(中国环球电视网)记录频道"],
    # 卫视 / 体育 / 纪录 / 少儿 / 特色
    "CETV-1": ["CETV1", "中国教育1", "中国教育1台", "中国教育一套", "中国教育电视台1"],
    "CETV-2": ["CETV2", "中国教育2", "中国教育2台", "中国教育电视台2"],
    "CETV-3": ["CETV3", "中国教育3", "中国教育3台", "中国教育电视台3"],
    "CETV-4": ["CETV4", "中国教育4", "中国教育4台", "中国教育电视台4"],
    "海南卫视": ["旅游卫视"],
    "大湾区卫视": ["南方卫视", "广东南方卫视"],
    "海峡卫视": ["福建海峡卫视", "福建海峡卫视国际频道"],
    "农林卫视": ["陕西农林卫视"],
    "北京体育休闲": ["BRTV体育休闲", "北京冬奥纪实"],
    "五星体育": ["上海五星体育", "五星体育频道"],
    "广东体育": ["广东体育频道"],
    "卡酷少儿": ["BRTV卡酷少儿", "北京卡酷少儿"],
    "优漫卡通": ["江苏优漫卡通"],
    "哈哈炫动": ["炫动卡通"],
    "梨园频道": ["梨园"],
    "国学频道": ["国学"],
    "重庆汽摩": ["汽摩"],
    "求索纪录": ["求索记录"],
    "之江纪录": ["浙江数码时代"],
    "金鹰纪实": ["湖南金鹰纪实"],
    "第一财经": ["上海第一财经"],
    # 省级/重点市地方台
    "上海教育": ["上海教育台"],
    "深圳移动电视": ["深圳移动"],
    "江西移动电视": ["江西移动"],
    "江西少儿家庭": ["江西少儿"],
    "内蒙农牧": ["内蒙古农牧"],
    "内蒙少儿": ["内蒙古少儿"],
    "内蒙经济": ["内蒙古经济"],
    "东莞新闻综合": ["东莞新闻"],
    "浙江钱江都市": ["浙江钱江", "钱江都市"],
    "浙江教科影视": ["浙江教科", "浙江教育科技"],
    "浙江民生休闲": ["浙江民生"],
    "浙江经济生活": ["浙江经视", "浙江经济"],
    "浙江国际": ["浙江电视台国际频道"],
    # 国际 / 欧美体育 / 纪录
    "ESPN (United States)": ["ESPN"],
    "ESPN 2": ["ESPN2", "ESPN 2"],
    "Real Madrid TV English": ["Real Madrid", "Real Madrid TV"],
    "W-Sport": ["W-Sport"],
    "CNA 新加坡新闻": ["CNA", "Channel NewsAsia", "新加坡国际", "亚洲新闻台"],
    "CNN": ["CNN", "CNN International", "CNN国际新闻网络"],
    "BBC News": ["BBC News", "BBC News (North America)"],
    "Discovery": ["Discovery", "Discovery Channel", "Discovery Asia"],
    "Law & Crime": ["Law and Crime", "Law & Crime"],
    "StarPlus": ["STAR Plus", "STAR PLUS"],
}

# 规范化 canonical tvg-id 特例（简洁、无空格、易读、对酷9和APTV友好）
_CANONICAL_ID_OVERRIDES = {
    "ESPN (United States)": "ESPN",
    "ESPN 2": "ESPN2",
    "Real Madrid TV English": "RealMadridTV",
    "CNA 新加坡新闻": "CNA",
    "BBC News": "BBCNews",
    "Law & Crime": "LawAndCrime",
    "TVB J2": "TVBJ2",
    "CGTN 纪录": "CGTN纪录",
}


def to_simplified(text):
    """将繁体中文与全角字符统一转为简体半角"""
    if not text:
        return ""
    return text.translate(_FULLWIDTH_TRANS).translate(_T2S_TRANS)


def sanitize_xml_text(text):
    """清理 XML 1.0 不允许的控制字符"""
    if not text:
        return ""
    return _XML_ILLEGAL_RE.sub("", text).strip()


def clean_epg_display_name(name):
    """清理 EPG 源中的地区前缀（如 'HK - '）及清晰度尾缀，保留有意义的频道名"""
    if not name:
        return ""
    s = sanitize_xml_text(name).translate(_FULLWIDTH_TRANS)
    s = re.sub(r"^(?:[A-Z]{2}\s*-\s*|-\s+)", "", s.strip())
    if not re.search(r"cctv[-\s]?[48]k", s, re.IGNORECASE):
        s = re.sub(r"\(\s*(?:HD|SD|FHD|UHD|高清|超清|标清)\s*\)", "", s, flags=re.IGNORECASE)
        s = re.sub(
            r"(?:[\s\-_]+(?:HD|SD|FHD|UHD)|(?<=[\u4e00-\u9fff])(?:HD|SD|高清|超清|标清))$",
            "",
            s,
            flags=re.IGNORECASE,
        )
    return re.sub(r"\s+", " ", s).strip()


def simplify_epg_key(name):
    """生成用于精确匹配的规范化查找键（繁转简、去标点空格、保留 +）"""
    if not name:
        return ""
    cleaned = clean_epg_display_name(name)
    simp = to_simplified(cleaned)
    return re.sub(r"[^\w+\u4e00-\u9fff]", "", simp.lower())


def epg_lookup_candidates(title, existing_tvg_id=""):
    """为 M3U 频道生成按优先级排序的 EPG 查找键列表"""
    candidates = []
    seen = set()

    def add(raw):
        k = simplify_epg_key(raw)
        if k and k not in seen:
            seen.add(k)
            candidates.append(k)

    add(title)
    for alias in EPG_CHANNEL_ALIASES.get(title, []):
        add(alias)

    # CCTV-5+ / CCTV-4K / CCTV-8K / CCTV-4 欧洲/美洲 / CCTV-1..17
    if re.match(r"^CCTV[-\s]?5\+", title, re.IGNORECASE):
        add("CCTV5+")
        add("CCTV5PLUS")
    else:
        m_4k = re.match(r"^CCTV[-\s]?([48]K)\b", title, re.IGNORECASE)
        if m_4k:
            add(f"CCTV{m_4k.group(1)}")
        elif re.match(r"^CCTV[-\s]?4\s*欧洲", title, re.IGNORECASE):
            add("CCTV4欧洲")
            add("CCTV4EUO")
        elif re.match(r"^CCTV[-\s]?4\s*美洲", title, re.IGNORECASE):
            add("CCTV4美洲")
            add("CCTV4AME")
        else:
            m_num = re.match(r"^CCTV[-\s]?(\d+)(?!\+)", title, re.IGNORECASE)
            if m_num:
                add(f"CCTV{m_num.group(1)}")

    # CCTV 付费频道：CCTV 风云剧场 -> CCTV风云剧场 / 风云剧场
    m_pay = re.match(r"^CCTV\s+(.+)$", title, re.IGNORECASE)
    if m_pay:
        add(m_pay.group(1))

    # 去掉长中文频道名末尾“电视台/频道/台”（确保剩余至少 3 字，防止误匹配短台名）
    for suffix in ("电视台", "频道", "台"):
        if title.endswith(suffix) and len(title) - len(suffix) >= 3:
            add(title[: -len(suffix)])

    # 仅在非纯数字且不含冲突的 '+' 标记时，将原 M3U tvg-id 作为兜底查找键
    if existing_tvg_id and not existing_tvg_id.isdigit():
        # 防止旧 M3U 里 CCTV-5 误带 CCTV-5+ 的 tvg-id
        if ("+" in existing_tvg_id) == ("+" in title):
            base_id = existing_tvg_id.split("@", 1)[0]
            base_id = re.sub(r"\.[a-z]{2}$", "", base_id, flags=re.IGNORECASE)
            add(base_id)

    return candidates


def canonical_channel_id(title, used_ids=None):
    """生成规范、语义化、无特殊符号（避免 + 等字符在酷9/APTV 匹配中失效）且唯一的 <channel id> / tvg-id"""
    t = (title or "").strip()
    if t in _CANONICAL_ID_OVERRIDES:
        base = _CANONICAL_ID_OVERRIDES[t]
    elif re.match(r"^CCTV[-\s]?5\+", t, re.IGNORECASE):
        base = "CCTV5PLUS"
    else:
        m_4k = re.match(r"^CCTV[-\s]?([48]K)\b", t, re.IGNORECASE)
        if m_4k:
            base = f"CCTV{m_4k.group(1).upper()}"
        elif re.match(r"^CCTV[-\s]?4\s*欧洲", t, re.IGNORECASE):
            base = "CCTV4EUO"
        elif re.match(r"^CCTV[-\s]?4\s*美洲", t, re.IGNORECASE):
            base = "CCTV4AME"
        else:
            m_num = re.match(r"^CCTV[-\s]?(\d+)(?!\+)", t, re.IGNORECASE)
            if m_num:
                base = f"CCTV{m_num.group(1)}"
            else:
                cleaned = t.replace("+", "PLUS").replace("&", "And")
                cleaned = re.sub(r"[^\w\u4e00-\u9fff-]", "", cleaned)
                base = cleaned or "CH"

    if used_ids is None:
        return base
    cid = base
    idx = 2
    while cid in used_ids:
        cid = f"{base}_{idx}"
        idx += 1
    used_ids.add(cid)
    return cid


def build_display_names(title, tvg_name, canon_id, source_display_names=None):
    """为 <channel> 构建多条 <display-name>，兼顾 APTV（tvg-id）与酷9（频道名/tvg-name/简名）"""
    names = []
    seen = set()

    def add(val):
        v = sanitize_xml_text(val)
        if v and v not in seen:
            seen.add(v)
            names.append(v)

    add(title)
    add(tvg_name)
    add(canon_id)

    # CCTV 短名（例如 CCTV-1 / CCTV1）
    if re.match(r"^CCTV[-\s]?5\+", title, re.IGNORECASE):
        add("CCTV-5+")
        add("CCTV5+")
    else:
        m_num = re.match(r"^CCTV[-\s]?(\d+)(?!\+)", title, re.IGNORECASE)
        if m_num:
            add(f"CCTV-{m_num.group(1)}")
            add(f"CCTV{m_num.group(1)}")
        m_pay = re.match(r"^CCTV\s+(.+)$", title, re.IGNORECASE)
        if m_pay:
            add(m_pay.group(1))

    # 精选别名（前 3 个，避免 XML 过度膨胀）
    for alias in EPG_CHANNEL_ALIASES.get(title, [])[:3]:
        add(alias)

    # 补充命中源的主显示名（清理地区前缀后的名称）
    for sn in (source_display_names or [])[:2]:
        cleaned = clean_epg_display_name(sn)
        add(cleaned)

    return names


def resolve_source_tz_override(epg_url, config=None):
    """返回配置中显式指定的 EPG 源时区覆盖（如 '+0800'），未配置返回 None（交由自动锚点检测）"""
    if not epg_url:
        return None
    overrides = (config or {}).get("epg_source_tz_overrides") or {}
    for pattern, tz in overrides.items():
        if not pattern or not tz:
            continue
        if pattern == epg_url or re.search(pattern, epg_url, re.IGNORECASE):
            return str(tz).strip()
    return None


def _vote_utc_anchor(raw_start_str, title_txt):
    """
    对声明为 UTC (+0000/Z) 的节目执行时钟锚点投票，自动识别“实为 +0800 本地时间却误标 +0000”的通病源。
    返回 (true_utc_vote, fake_utc_cst8_vote)。
    """
    m = _XMLTV_TIME_RE.match((raw_start_str or "").strip())
    if not m:
        return 0, 0
    tz_part = (m.group(2) or "").upper()
    if tz_part not in ("+0000", "+00:00", "-0000", "Z", "UTC"):
        return 0, 0
    digits = m.group(1)
    if len(digits) < 12:
        return 0, 0
    raw_h = int(digits[8:10])
    raw_m = int(digits[10:12])

    t_simp = to_simplified(title_txt)

    # 锚点 1：新闻联播直播固定 19:00 CST (= 11:00 UTC)
    if _ANCHOR_XINWEN_RE.match(t_simp):
        if raw_h == 19 and raw_m == 0:
            return 0, 1
        if raw_h == 11 and raw_m == 0:
            return 1, 0
        return 0, 0

    # 锚点 2：翡翠台/TVB 六点半新闻报道固定 18:30 CST (= 10:30 UTC)
    if _ANCHOR_630_RE.search(title_txt):
        if raw_h == 18 and raw_m == 30:
            return 0, 1
        if raw_h == 10 and raw_m == 30:
            return 1, 0
        return 0, 0

    # 锚点 3：标题自带播报整点的新闻节目（如 1400整點新聞 / 16整點新聞 / News On The Hour 1500）
    if raw_m == 0:
        for regex in _ANCHOR_HOUR_TITLE_RES:
            mh = regex.search(title_txt)
            if mh:
                exp_h = int(mh.group(1))
                if raw_h == exp_h:
                    return 0, 1
                if (raw_h + 8) % 24 == exp_h:
                    return 1, 0
                return 0, 0

    return 0, 0


def parse_xmltv_time(timestr, force_tz=None):
    """解析 XMLTV 时间字符串为 UTC aware datetime（支持对误标时区的源强制按真实时区解释）"""
    if not timestr:
        return None
    m = _XMLTV_TIME_RE.match(timestr.strip())
    if not m:
        return None
    digits = m.group(1)
    tz_str = (force_tz or m.group(2) or "+0800").upper()
    if len(digits) < 14:
        digits = digits.ljust(14, "0")
    elif len(digits) > 14:
        digits = digits[:14]
    try:
        dt = datetime.datetime.strptime(digits, "%Y%m%d%H%M%S")
        if tz_str in ("Z", "UTC"):
            offset = datetime.timezone.utc
        else:
            tz_clean = tz_str.replace(":", "")
            sign = -1 if tz_clean.startswith("-") else 1
            hh = int(tz_clean[1:3])
            mm = int(tz_clean[3:5]) if len(tz_clean) >= 5 else 0
            offset = datetime.timezone(datetime.timedelta(minutes=sign * (hh * 60 + mm)))
        return dt.replace(tzinfo=offset).astimezone(datetime.timezone.utc)
    except Exception:
        return None


def format_xmltv_time_cst(dt_utc):
    """格式化为统一北京时间 XMLTV 时间串 YYYYMMDDHHMMSS +0800"""
    return dt_utc.astimezone(CST_TZ).strftime("%Y%m%d%H%M%S +0800")


def _epg_cache_filename(epg_url):
    parsed = urlparse(epg_url)
    base = os.path.basename(parsed.path.strip("/")) or "epg.xml"
    digest = hashlib.md5(epg_url.encode("utf-8")).hexdigest()[:10]
    host_parts = parsed.netloc.split(".")
    domain = host_parts[-2] if len(host_parts) > 1 else parsed.netloc
    domain = domain.replace(":", "_").replace("-", "_").replace(".", "_")
    return re.sub(r"[^\w.-]", "_", f"{domain}_{digest}_{base}")


def _fetch_single_epg_bytes(epg_url, cache_dir, ttl_sec, force_refresh, max_retries, retry_backoff, headers, timeout):
    """下载单个 EPG 源（支持缓存命中、强制刷新与失败降级复用旧缓存）"""
    cache_path = os.path.join(cache_dir, _epg_cache_filename(epg_url))

    # 1. 非强制刷新且缓存有效时直接读取缓存
    if not force_refresh and os.path.exists(cache_path) and os.path.getsize(cache_path) > 64:
        age_sec = time.time() - os.path.getmtime(cache_path)
        if age_sec <= ttl_sec:
            try:
                with open(cache_path, "rb") as f:
                    raw = f.read()
                logger.info(f"EPG 命中缓存 ({age_sec / 3600:.1f}h 前): {epg_url}")
                return epg_url, raw, "cache"
            except Exception as e:
                logger.warning(f"读取 EPG 缓存失败，将重新下载: {cache_path}, 错误: {e}")

    # 2. 网络拉取（瞬时错误重试）
    raw_bytes = None
    for attempt in range(max_retries + 1):
        try:
            resp = requests.get(epg_url, headers=headers, timeout=timeout)
            if resp.status_code == 200 and len(resp.content) > 64:
                raw_bytes = resp.content
                break
            logger.warning(f"下载 EPG 失败 (HTTP {resp.status_code}): {epg_url}")
            break
        except _EPG_TRANSIENT_ERRORS as e:
            if attempt < max_retries:
                delay = retry_backoff * (attempt + 1)
                logger.warning(
                    f"下载 EPG 瞬时异常({type(e).__name__})，{delay:.1f}s 后重试 {attempt + 1}/{max_retries}: {epg_url}"
                )
                time.sleep(delay)
            else:
                logger.warning(f"下载 EPG 重试耗尽({type(e).__name__}): {epg_url}, 错误: {e}")
        except Exception as e:
            logger.warning(f"下载 EPG 出错: {epg_url}, 错误: {e}")
            break

    # 校验可解压且包含基本 XML 标签后再原子落盘
    if raw_bytes is not None:
        try:
            probe = gzip.decompress(raw_bytes) if raw_bytes[:2] == b"\x1f\x8b" else raw_bytes
            if b"<tv" in probe[:4096] or b"<channel" in probe[:8192]:
                tmp_path = cache_path + ".tmp"
                with open(tmp_path, "wb") as f:
                    f.write(raw_bytes)
                os.replace(tmp_path, cache_path)
                logger.info(f"下载 EPG 成功 ({len(raw_bytes) // 1024}KB): {epg_url}")
                return epg_url, raw_bytes, "network"
            logger.warning(f"EPG 内容非有效 XMLTV，丢弃: {epg_url}")
        except Exception as e:
            logger.warning(f"校验/解压 EPG 失败: {epg_url}, 错误: {e}")

    # 3. 失败降级复用旧缓存
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > 64:
        try:
            age_hours = (time.time() - os.path.getmtime(cache_path)) / 3600.0
            with open(cache_path, "rb") as f:
                stale_raw = f.read()
            logger.warning(f"EPG 下载异常，降级复用 {age_hours:.1f}h 前旧缓存: {epg_url}")
            return epg_url, stale_raw, "stale_cache"
        except Exception as e:
            logger.warning(f"复用旧 EPG 缓存失败: {cache_path}, 错误: {e}")

    return epg_url, None, "failed"


def _parse_single_source_xml(
    raw_bytes,
    target_keys,
    window_start_utc,
    window_end_utc,
    now_utc,
    today_cst,
    tomorrow_cst,
    force_tz=None,
):
    """
    流式解析单个 XMLTV 字节流，仅提取与目标查找键匹配的频道及其时间窗口内节目；
    并在单遍扫描内自动完成 UTC (+0000) 假时区漂移检测与纠偏。
    返回 (key_to_cids, channel_meta, channel_progs, channel_stats, auto_tz_fix)
    """
    xml_bytes = gzip.decompress(raw_bytes) if raw_bytes[:2] == b"\x1f\x8b" else raw_bytes
    key_to_cids = defaultdict(list)  # simp_key -> list of cid
    channel_meta = {}  # cid -> {"names": [...], "icon": "..."}
    interesting_cids = set()
    raw_progs = defaultdict(list)  # cid -> list of prog dicts (pre-shift)
    saw_channel_tag = False

    # 未显式强制时区时，预留 ±8h 缓冲窗口，待单遍扫描完时钟锚点后决定是否纠偏
    margin = datetime.timedelta(hours=8) if force_tz is None else datetime.timedelta(0)
    collect_start = window_start_utc - margin
    collect_end = window_end_utc + margin
    true_utc_votes = 0
    fake_utc_cst8_votes = 0

    for _, elem in ET.iterparse(io.BytesIO(xml_bytes), events=("end",)):
        tag = elem.tag
        if tag == "channel":
            saw_channel_tag = True
            cid = (elem.get("id") or "").strip()
            if cid and cid != "9999":
                dns = []
                for dn in elem.findall("display-name"):
                    if dn.text and dn.text.strip():
                        dns.append(dn.text.strip())
                keys = set()
                if not cid.isdigit():
                    k_id = simplify_epg_key(cid)
                    if k_id:
                        keys.add(k_id)
                for dn in dns:
                    k_dn = simplify_epg_key(dn)
                    if k_dn:
                        keys.add(k_dn)
                matched_keys = keys & target_keys
                if matched_keys:
                    interesting_cids.add(cid)
                    icon_el = elem.find("icon")
                    icon_src = (icon_el.get("src") or "").strip() if icon_el is not None else ""
                    if cid not in channel_meta:
                        channel_meta[cid] = {"names": dns or [cid], "icon": icon_src}
                    else:
                        for n in dns:
                            if n not in channel_meta[cid]["names"]:
                                channel_meta[cid]["names"].append(n)
                        if not channel_meta[cid]["icon"] and icon_src:
                            channel_meta[cid]["icon"] = icon_src
                    for mk in matched_keys:
                        if cid not in key_to_cids[mk]:
                            key_to_cids[mk].append(cid)
            elem.clear()
        elif tag == "programme":
            raw_start = elem.get("start", "")
            title_el = elem.find("title")
            title_txt = sanitize_xml_text(title_el.text if title_el is not None else "")

            # 对全源采样时钟锚点（含未在 M3U 中但公认固定播报时刻的频道，如華視/翡翠台/卫视新闻联播）
            if force_tz is None and title_txt and (true_utc_votes + fake_utc_cst8_votes) < 200:
                v_utc, v_cst8 = _vote_utc_anchor(raw_start, title_txt)
                true_utc_votes += v_utc
                fake_utc_cst8_votes += v_cst8

            cid = (elem.get("channel") or "").strip()
            # 标准 XMLTV 中 <channel> 总在 <programme> 之前，直接跳过未命中的海量频道以大幅提速
            if saw_channel_tag and cid not in interesting_cids:
                elem.clear()
                continue
            s_dt = parse_xmltv_time(raw_start, force_tz=force_tz)
            e_dt = parse_xmltv_time(elem.get("stop", ""), force_tz=force_tz)
            if title_txt and s_dt and e_dt and e_dt > s_dt and e_dt > collect_start and s_dt < collect_end:
                title_lang = (title_el.get("lang") or "").strip() if title_el is not None else ""
                sub_el = elem.find("sub-title")
                sub_txt = sanitize_xml_text(sub_el.text if sub_el is not None else "")
                desc_el = elem.find("desc")
                desc_txt = sanitize_xml_text(desc_el.text if desc_el is not None else "")
                cat_el = elem.find("category")
                cat_txt = sanitize_xml_text(cat_el.text if cat_el is not None else "")

                raw_progs[cid].append({
                    "start_dt": s_dt,
                    "stop_dt": e_dt,
                    "title": title_txt,
                    "title_lang": title_lang,
                    "sub_title": sub_txt,
                    "desc": desc_txt,
                    "category": cat_txt,
                })
            elem.clear()

    # 根据时钟锚点投票决定是否自动执行 -8h 纠偏（实为 +0800 却误标 +0000）
    shift = datetime.timedelta(0)
    auto_tz_fix = None
    if force_tz is None and fake_utc_cst8_votes >= 2 and fake_utc_cst8_votes > true_utc_votes * 2:
        shift = datetime.timedelta(hours=-8)
        auto_tz_fix = f"+0800(auto:{fake_utc_cst8_votes}v{true_utc_votes})"

    channel_progs = defaultdict(list)
    channel_stats = {}  # cid -> [has_now, today_cnt, tmrw_cnt, total_cnt, zh_title_cnt]
    for cid, plist in raw_progs.items():
        for p in plist:
            s_dt = p["start_dt"] + shift
            e_dt = p["stop_dt"] + shift
            if not (e_dt > window_start_utc and s_dt < window_end_utc):
                continue
            if shift:
                p = dict(p, start_dt=s_dt, stop_dt=e_dt)
            channel_progs[cid].append(p)
            st = channel_stats.get(cid)
            if st is None:
                st = [False, 0, 0, 0, 0]
                channel_stats[cid] = st
            st[3] += 1
            d_cst = s_dt.astimezone(CST_TZ).strftime("%Y%m%d")
            if d_cst == today_cst:
                st[1] += 1
            elif d_cst == tomorrow_cst:
                st[2] += 1
            if s_dt <= now_utc < e_dt:
                st[0] = True
            if _CHINESE_RE.search(p["title"]):
                st[4] += 1

    return key_to_cids, channel_meta, channel_progs, channel_stats, auto_tz_fix


def _normalize_channel_entries(channels):
    """
    兼容多种调用方传入的频道集合格式：
    - list of (name, {"info": dict, "sources": ...})  [main.py sorted_channels]
    - dict of name -> {"info": dict, "sources": ...}  [main.py channels_by_name]
    - list of info dicts                              [parse_m3u_channels / tests]
    返回 list of info dicts（原字典引用，便于回写 tvg-id / tvg-logo）。
    """
    infos = []
    if isinstance(channels, dict):
        for name, data in channels.items():
            info = data["info"] if isinstance(data, dict) and "info" in data else data
            if isinstance(info, dict):
                if not info.get("title"):
                    info["title"] = name
                infos.append(info)
    else:
        for item in channels:
            if isinstance(item, tuple) and len(item) == 2:
                name, data = item
                info = data["info"] if isinstance(data, dict) and "info" in data else data
                if isinstance(info, dict):
                    if not info.get("title"):
                        info["title"] = name
                    infos.append(info)
            elif isinstance(item, dict):
                info = item["info"] if "info" in item and isinstance(item["info"], dict) else item
                infos.append(info)
    return infos


def _dedup_and_sort_programmes(progs):
    """按开始时间排序并去除同源内完全重复的 (start, stop) 节目条目"""
    sorted_progs = sorted(progs, key=lambda p: (p["start_dt"], p["stop_dt"]))
    deduped = []
    seen = set()
    for p in sorted_progs:
        key = (p["start_dt"], p["stop_dt"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(p)
    return deduped


def _write_epg_files_atomic(matched_records, output_dir):
    """原子生成 data/output/epg.xml 与 data/output/epg.xml.gz"""
    os.makedirs(output_dir, exist_ok=True)
    xml_path = os.path.join(output_dir, "epg.xml")
    gz_path = os.path.join(output_dir, "epg.xml.gz")

    root = ET.Element(
        "tv",
        {
            "generator-info-name": "iptv-sources-local-epg",
            "date": datetime.datetime.now(CST_TZ).strftime("%Y%m%d%H%M%S +0800"),
        },
    )

    # 先写全部 <channel>
    for rec in matched_records:
        ch_el = ET.SubElement(root, "channel", {"id": rec["canon_id"]})
        for dname in rec["display_names"]:
            dn_el = ET.SubElement(ch_el, "display-name")
            dn_el.text = dname
        if rec.get("icon"):
            ET.SubElement(ch_el, "icon", {"src": rec["icon"]})

    # 再写全部 <programme>
    total_progs = 0
    for rec in matched_records:
        cid = rec["canon_id"]
        for p in rec["programmes"]:
            p_el = ET.SubElement(
                root,
                "programme",
                {
                    "start": format_xmltv_time_cst(p["start_dt"]),
                    "stop": format_xmltv_time_cst(p["stop_dt"]),
                    "channel": cid,
                },
            )
            t_attrs = {"lang": p["title_lang"]} if p.get("title_lang") else {}
            t_el = ET.SubElement(p_el, "title", t_attrs)
            t_el.text = p["title"]
            if p.get("sub_title"):
                st_el = ET.SubElement(p_el, "sub-title")
                st_el.text = p["sub_title"]
            if p.get("desc"):
                d_el = ET.SubElement(p_el, "desc")
                d_el.text = p["desc"]
            if p.get("category"):
                c_el = ET.SubElement(p_el, "category")
                c_el.text = p["category"]
            total_progs += 1

    xml_bytes = b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="utf-8")

    tmp_xml = xml_path + ".tmp"
    with open(tmp_xml, "wb") as f:
        f.write(xml_bytes)
    os.replace(tmp_xml, xml_path)

    tmp_gz = gz_path + ".tmp"
    with open(tmp_gz, "wb") as raw_f:
        with gzip.GzipFile(filename="epg.xml", mode="wb", fileobj=raw_f, compresslevel=6) as gz_f:
            gz_f.write(xml_bytes)
    os.replace(tmp_gz, gz_path)

    return xml_path, gz_path, total_progs


def build_epg_for_channels(
    channels,
    config,
    base_dir=None,
    output_dir=None,
    force_refresh=False,
    now_utc=None,
):
    """
    为指定频道集合聚合生成本机 EPG（epg.xml + epg.xml.gz），并将匹配的规范 tvg-id
    （及缺失的 tvg-logo）同步写回每个频道的 info 字典。

    若全部上游源下载/解析均失败且无有效节目数据，则保留原有 epg.xml / epg.xml.gz 不覆盖。
    """
    t0 = time.time()
    cfg = config or {}
    epg_urls = [u for u in (cfg.get("epg_urls") or []) if isinstance(u, str) and u.strip()]
    root_dir = base_dir or os.path.dirname(os.path.abspath(__file__))
    if output_dir is None:
        out_cfg = cfg.get("output_dir", os.path.join("data", "output"))
        output_dir = out_cfg if os.path.isabs(out_cfg) else os.path.join(root_dir, out_cfg)

    cache_cfg = cfg.get("epg_cache_dir", os.path.join("data", "epg_cache"))
    cache_dir = cache_cfg if os.path.isabs(cache_cfg) else os.path.join(root_dir, cache_cfg)
    os.makedirs(cache_dir, exist_ok=True)

    channel_infos = _normalize_channel_entries(channels)
    result = {
        "written": False,
        "epg_xml_path": os.path.join(output_dir, "epg.xml"),
        "epg_gz_path": os.path.join(output_dir, "epg.xml.gz"),
        "total_channels": len(channel_infos),
        "matched_channels": 0,
        "playing_now_channels": 0,
        "total_programmes": 0,
        "sources_loaded": 0,
        "sources_failed": 0,
        "matched_tvg_ids": {},
        "matched_logos": {},
        "by_group": {},
        "source_winners": {},
    }

    if not epg_urls or not channel_infos:
        logger.warning("未配置 epg_urls 或频道列表为空，跳过本机 EPG 生成")
        return result

    now_utc = now_utc or datetime.datetime.now(datetime.timezone.utc)
    now_cst = now_utc.astimezone(CST_TZ)
    today_cst = now_cst.strftime("%Y%m%d")
    tomorrow_cst = (now_cst + datetime.timedelta(days=1)).strftime("%Y%m%d")

    # 时间窗口：昨天 18:00 (CST) 至 未来 3 天末尾 (today + 4 days 00:00 CST)
    today_midnight_cst = now_cst.replace(hour=0, minute=0, second=0, microsecond=0)
    window_start_utc = (today_midnight_cst - datetime.timedelta(hours=6)).astimezone(datetime.timezone.utc)
    window_end_utc = (today_midnight_cst + datetime.timedelta(days=4)).astimezone(datetime.timezone.utc)

    # 预计算所有目标频道的查找键集合，用于流式 XML 解析剪枝
    per_channel_cands = []
    all_target_keys = set()
    for info in channel_infos:
        title = (info.get("title") or info.get("tvg-name") or "").strip()
        cands = epg_lookup_candidates(title, info.get("tvg-id", ""))
        per_channel_cands.append((info, title, cands))
        all_target_keys.update(cands)

    ttl_hours = float(cfg.get("epg_cache_ttl_hours", 4))
    ttl_sec = ttl_hours * 3600.0
    max_retries = max(0, int(cfg.get("download_retries", 2)))
    retry_backoff = float(cfg.get("download_retry_backoff", 1.5))
    timeout = float(cfg.get("epg_download_timeout", 45))
    headers = {
        "User-Agent": cfg.get("user_agent", "Mozilla/5.0"),
        "Accept": "*/*",
    }

    logger.info(
        f"开始构建本机聚合 EPG：{len(epg_urls)} 个源，{len(channel_infos)} 个频道 "
        f"(force={force_refresh}, ttl={ttl_hours:.1f}h)"
    )

    # 并发获取各 EPG 源原始字节
    workers = min(6, max(1, len(epg_urls)))
    fetched_sources = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [
            ex.submit(
                _fetch_single_epg_bytes,
                url,
                cache_dir,
                ttl_sec,
                force_refresh,
                max_retries,
                retry_backoff,
                headers,
                timeout,
            )
            for url in epg_urls
        ]
        for fut in futs:
            fetched_sources.append(fut.result())

    # 流式解析各源（仅保留与当前 M3U 匹配的频道及窗口内节目）
    parsed_sources = []
    for src_idx, (url, raw_bytes, mode) in enumerate(fetched_sources):
        if raw_bytes is None:
            result["sources_failed"] += 1
            continue
        try:
            tz_override = resolve_source_tz_override(url, cfg)
            key_to_cids, ch_meta, ch_progs, ch_stats, auto_tz_fix = _parse_single_source_xml(
                raw_bytes,
                all_target_keys,
                window_start_utc,
                window_end_utc,
                now_utc,
                today_cst,
                tomorrow_cst,
                force_tz=tz_override,
            )
            if ch_progs:
                parsed_sources.append((src_idx, url, key_to_cids, ch_meta, ch_progs, ch_stats))
                result["sources_loaded"] += 1
                applied_tz = tz_override or auto_tz_fix
                tz_note = f", tz_fix={applied_tz}" if applied_tz else ""
                logger.info(
                    f"解析 EPG 源成功 [{mode}{tz_note}]: {url} -> 命中候选 {len(ch_progs)} 台"
                )
            else:
                result["sources_failed"] += 1
                logger.warning(f"EPG 源在当前时间窗口内无匹配有效节目: {url}")
        except Exception as e:
            result["sources_failed"] += 1
            logger.warning(f"解析 EPG 源失败: {url}, 错误: {e}")

    if not parsed_sources:
        logger.error("所有 EPG 源均失败或无有效节目，保留已有 epg.xml / epg.xml.gz 不覆盖")
        return result

    # 逐频道择优选择单一最佳 (source, cid)
    used_ids = set()
    matched_records = []
    group_stats = defaultdict(lambda: {"total": 0, "matched": 0, "now": 0})
    source_win_counts = defaultdict(int)

    for info, title, cands in per_channel_cands:
        grp = (info.get("group-title") or "未知").strip()
        group_stats[grp]["total"] += 1
        if not title:
            continue

        prefers_zh = bool(_CHINESE_RE.search(title))
        best = None  # (score_tuple, src_idx, url, cid, meta, progs, stats)

        for src_idx, url, key_to_cids, ch_meta, ch_progs, ch_stats in parsed_sources:
            seen_cids_in_src = set()
            for cand_prio, key in enumerate(cands):
                cids = key_to_cids.get(key)
                if not cids:
                    continue
                for cid in cids:
                    if cid in seen_cids_in_src:
                        continue
                    seen_cids_in_src.add(cid)
                    st = ch_stats.get(cid)
                    if not st or st[3] == 0:
                        continue
                    has_now, today_cnt, tmrw_cnt, win_cnt, zh_cnt = st
                    # 评分优先级：
                    # 1) 覆盖当前正在播出的节目
                    # 2) 今日有节目 & 明日有节目（跨零点/未来连续性）
                    # 3) 今日节目完整度（>=4 条优先于稀疏占位源）
                    # 4) 中文频道名在同等覆盖下偏好中文节目单标题与精准名匹配（避免新加坡/北美英文版压过港台/国内中文版）
                    # 5) 今日+明日节目总数（上限 120 防止异常刷屏源主导）
                    # 6) 别名匹配优先级、时间窗口总节目数与源顺序
                    zh_bonus = 1 if (prefers_zh and zh_cnt * 2 >= win_cnt) else 0
                    exact_zh_bonus = 1 if (prefers_zh and cand_prio == 0) else 0
                    score = (
                        1 if has_now else 0,
                        1 if today_cnt > 0 else 0,
                        1 if tmrw_cnt > 0 else 0,
                        1 if today_cnt >= 4 else 0,
                        zh_bonus,
                        exact_zh_bonus,
                        min(today_cnt + tmrw_cnt, 120),
                        -cand_prio,
                        min(win_cnt, 300),
                        -src_idx,
                    )
                    if best is None or score > best[0]:
                        best = (score, src_idx, url, cid, ch_meta.get(cid, {}), ch_progs[cid], st)

        if best is None:
            continue

        _, _, win_url, _, meta, progs, st = best
        deduped_progs = _dedup_and_sort_programmes(progs)
        if not deduped_progs:
            continue

        canon_id = canonical_channel_id(title, used_ids)
        tvg_name = (info.get("tvg-name") or title).strip()
        display_names = build_display_names(title, tvg_name, canon_id, meta.get("names"))
        icon = (info.get("tvg-logo") or meta.get("icon") or "").strip()

        # 同步回写频道元数据，确保 M3U tvg-id 与 <channel id> 100% 一致
        info["tvg-id"] = canon_id
        result["matched_tvg_ids"][title] = canon_id
        if not info.get("tvg-logo") and meta.get("icon"):
            info["tvg-logo"] = meta["icon"]
            result["matched_logos"][title] = meta["icon"]

        matched_records.append({
            "canon_id": canon_id,
            "title": title,
            "group": grp,
            "display_names": display_names,
            "icon": icon,
            "programmes": deduped_progs,
            "has_now": bool(st[0]),
            "source_url": win_url,
        })
        group_stats[grp]["matched"] += 1
        if st[0]:
            group_stats[grp]["now"] += 1
            result["playing_now_channels"] += 1
        source_win_counts[win_url] += 1

    if not matched_records:
        logger.error("未能为任何频道匹配到有效节目单，保留已有 epg.xml / epg.xml.gz 不覆盖")
        return result

    xml_path, gz_path, total_progs = _write_epg_files_atomic(matched_records, output_dir)
    result["written"] = True
    result["epg_xml_path"] = xml_path
    result["epg_gz_path"] = gz_path
    result["matched_channels"] = len(matched_records)
    result["total_programmes"] = total_progs
    result["by_group"] = dict(group_stats)
    result["source_winners"] = dict(source_win_counts)

    elapsed = time.time() - t0
    gz_kb = os.path.getsize(gz_path) / 1024.0
    xml_kb = os.path.getsize(xml_path) / 1024.0
    logger.info(
        f"本机 EPG 构建完成: 匹配 {result['matched_channels']}/{result['total_channels']} 台 "
        f"(当前在播 {result['playing_now_channels']} 台), 节目 {total_progs} 条, "
        f"epg.xml={xml_kb:.1f}KB, epg.xml.gz={gz_kb:.1f}KB, 耗时 {elapsed:.2f}s"
    )
    return result


def _parse_extinf_line(extinf_line):
    """轻量解析 EXTINF 行（避免循环导入 main.py）"""
    info = {}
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
        info["title"] = extinf_line[comma_idx + 1 :].strip()
    else:
        attrs_part = extinf_line
    for key, val in re.findall(r'(\w+[-\w]*)\s*=\s*"([^"]*)"', attrs_part):
        v = val.strip()
        if v and v.lower() not in {"null", "none", "n/a", "undefined"}:
            info[key] = v
    return info


def _build_extinf_line(info):
    ordered_keys = ["tvg-id", "tvg-name", "tvg-logo", "group-title"]
    attrs = []
    emitted = set()
    for key in ordered_keys:
        if info.get(key):
            val = str(info[key]).replace('"', "'")
            attrs.append(f'{key}="{val}"')
            emitted.add(key)
    for key, value in info.items():
        if key == "title" or key in emitted or not value:
            continue
        val = str(value).replace('"', "'")
        attrs.append(f'{key}="{val}"')
    title = info.get("title", "")
    return f"#EXTINF:-1 {' '.join(attrs)},{title}" if attrs else f"#EXTINF:-1,{title}"


def parse_m3u_channels(m3u_path):
    """从已有 M3U 文件中读取去重后的频道元数据列表"""
    channels = []
    seen = set()
    with open(m3u_path, "r", encoding="utf-8", errors="ignore") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line.startswith("#EXTINF"):
                continue
            info = _parse_extinf_line(line)
            title = (info.get("title") or info.get("tvg-name") or "").strip()
            if not title or title in seen:
                continue
            seen.add(title)
            info["title"] = title
            if not info.get("tvg-name"):
                info["tvg-name"] = title
            channels.append(info)
    return channels


def sync_m3u_epg_fields(m3u_path, matched_tvg_ids, matched_logos=None, local_epg_url=None):
    """
    安全原地同步刷新 M3U 文件头部的 x-tvg-url 以及匹配频道的 tvg-id（与缺失 tvg-logo）。
    不改变频道顺序、直播源 URL 或 #EXTBURL 行；无任何变化时不重写文件。
    """
    if not m3u_path or not os.path.exists(m3u_path):
        return False

    matched_logos = matched_logos or {}
    with open(m3u_path, "r", encoding="utf-8", errors="ignore") as f:
        lines = f.read().splitlines()

    if not lines:
        return False

    changed = False
    new_lines = []

    # 1. 处理头部 #EXTM3U
    first = lines[0].lstrip("\ufeff")
    if first.startswith("#EXTM3U") and local_epg_url:
        expected_header = f'#EXTM3U x-tvg-url="{local_epg_url}"'
        if first != expected_header:
            changed = True
            new_lines.append(expected_header)
        else:
            new_lines.append(first)
    else:
        new_lines.append(first)

    # 2. 更新各 #EXTINF 行的 tvg-id 与缺失 tvg-logo
    updated_channels = 0
    for line in lines[1:]:
        if line.startswith("#EXTINF"):
            info = _parse_extinf_line(line)
            title = (info.get("title") or info.get("tvg-name") or "").strip()
            line_changed = False
            if title in matched_tvg_ids:
                new_id = matched_tvg_ids[title]
                if info.get("tvg-id") != new_id:
                    info["tvg-id"] = new_id
                    line_changed = True
            if title in matched_logos and not info.get("tvg-logo"):
                info["tvg-logo"] = matched_logos[title]
                line_changed = True
            if line_changed:
                new_lines.append(_build_extinf_line(info))
                changed = True
                updated_channels += 1
            else:
                new_lines.append(line)
        else:
            new_lines.append(line)

    if not changed:
        logger.info("M3U 中 x-tvg-url 与 tvg-id 均已最新，无需改写")
        return False

    tmp_path = m3u_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write("\n".join(new_lines) + "\n")
    os.replace(tmp_path, m3u_path)
    logger.info(f"已同步更新 M3U ({m3u_path})：变更 {updated_channels} 个频道 tvg-id / 头部 x-tvg-url")
    return True


def _setup_cli_logging():
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )


def main():
    _setup_cli_logging()
    parser = argparse.ArgumentParser(description="本机局域网聚合 EPG 生成工具")
    parser.add_argument("--config", default=None, help="config.json 路径")
    parser.add_argument("--m3u", default=None, help="目标 M3U 文件路径")
    parser.add_argument("--force", action="store_true", help="忽略本地缓存 TTL，强制重新下载上游 EPG")
    parser.add_argument("--no-sync-m3u", action="store_true", help="不回写更新 M3U 的 tvg-id 和 x-tvg-url")
    args = parser.parse_args()

    base_dir = os.path.dirname(os.path.abspath(__file__))
    config_path = args.config or os.path.join(base_dir, "config.json")
    with open(config_path, "r", encoding="utf-8") as f:
        config = json.load(f)

    output_dir = config.get("output_dir", os.path.join("data", "output"))
    if not os.path.isabs(output_dir):
        output_dir = os.path.join(base_dir, output_dir)
    m3u_path = args.m3u or os.path.join(output_dir, config.get("output_file", "iptv_collection.m3u"))

    # 独立文件锁（不与 run.sh 的 logs/.lock 冲突）
    logs_dir = os.path.join(base_dir, "logs")
    os.makedirs(logs_dir, exist_ok=True)
    lock_path = os.path.join(logs_dir, ".epg_builder.lock")
    with open(lock_path, "w", encoding="utf-8") as lock_f:
        try:
            fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            logger.info("已有 epg_builder 实例在运行，跳过本次执行")
            return 0

        if not os.path.exists(m3u_path):
            logger.error(f"未找到 M3U 文件: {m3u_path}")
            return 1

        channels = parse_m3u_channels(m3u_path)
        res = build_epg_for_channels(
            channels,
            config,
            base_dir=base_dir,
            output_dir=output_dir,
            force_refresh=args.force,
        )
        if not res["written"]:
            return 1

        if not args.no_sync_m3u:
            sync_m3u_epg_fields(
                m3u_path,
                res["matched_tvg_ids"],
                res["matched_logos"],
                local_epg_url=config.get("local_epg_url"),
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
