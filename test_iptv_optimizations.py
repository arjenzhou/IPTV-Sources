#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import datetime
import gzip
import json
import os
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET
from unittest.mock import MagicMock, patch

import requests

import epg_builder
import main as iptv_main
from collector import IPTVSourceCollector


class TestCollectorCacheAndRetry(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.cfg = {
            "sources": ["https://example.com/list.m3u"],
            "download_retries": 2,
            "download_retry_backoff": 0.01,
        }
        self.collector = IPTVSourceCollector(self.cfg)
        self.collector.sources_dir = os.path.join(self.tmpdir.name, "sources")
        os.makedirs(self.collector.sources_dir, exist_ok=True)
        self.collector.cache_meta_path = os.path.join(self.tmpdir.name, "source_cache.json")
        self.collector._cache_meta = {
            "https://example.com/list.m3u": {"etag": '"v1"', "last_modified": "Mon, 01 Jan 2026 00:00:00 GMT"}
        }

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_304_refreshes_mtime(self):
        url = "https://example.com/list.m3u"
        local_path = os.path.join(self.collector.sources_dir, self.collector._get_filename_from_url(url))
        with open(local_path, "w", encoding="utf-8") as f:
            f.write("#EXTM3U\n#EXTINF:-1,CCTV-1\nhttp://a.example/1.m3u8\n")
        old_ts = time.time() - 10 * 86400
        os.utime(local_path, (old_ts, old_ts))

        mock_resp = MagicMock(status_code=304)
        with patch("collector.requests.get", return_value=mock_resp):
            got = self.collector._download_source(url)

        self.assertEqual(got, local_path)
        new_mtime = os.path.getmtime(local_path)
        self.assertGreater(new_mtime, old_ts + 86400 * 9)

    def test_transient_error_retries_then_succeeds(self):
        url = "https://example.com/list.m3u"
        ok_resp = MagicMock(status_code=200, headers={"ETag": '"v2"'})
        ok_resp.apparent_encoding = "utf-8"
        ok_resp.text = "#EXTM3U\n#EXTINF:-1,CCTV-1\nhttp://a.example/1.m3u8\n"

        side_effects = [
            requests.exceptions.SSLError("eof"),
            requests.exceptions.Timeout("timed out"),
            ok_resp,
        ]
        with patch("collector.requests.get", side_effect=side_effects) as m_get:
            got = self.collector._download_source(url)

        self.assertIsNotNone(got)
        self.assertTrue(os.path.exists(got))
        self.assertEqual(m_get.call_count, 3)

    def test_transient_error_exhausted_falls_back_to_cache(self):
        url = "https://example.com/list.m3u"
        local_path = os.path.join(self.collector.sources_dir, self.collector._get_filename_from_url(url))
        with open(local_path, "w", encoding="utf-8") as f:
            f.write("#EXTM3U\n#EXTINF:-1,CCTV-1\nhttp://a.example/1.m3u8\n")

        with patch("collector.requests.get", side_effect=requests.exceptions.ConnectionError("reset")) as m_get:
            got = self.collector._download_source(url)

        self.assertEqual(got, local_path)
        self.assertEqual(m_get.call_count, 3)


class TestEPGCacheAndMatching(unittest.TestCase):
    SAMPLE_XML = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b"<tv>"
        b'<channel id="CCTV1"><display-name>CCTV1</display-name><icon src="https://img.example/cctv1.png"/></channel>'
        b'<channel id="CCTV5"><display-name>CCTV5</display-name></channel>'
        b'<channel id="CCTV5+"><display-name>CCTV5+</display-name></channel>'
        b'<channel id="51"><display-name>CCTV1</display-name></channel>'
        b"</tv>"
    )

    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_epg_download_cache_hit_and_stale_fallback(self):
        cfg = {
            "epg_urls": ["https://epg.example/e.xml.gz"],
            "epg_cache_dir": os.path.join(self.tmpdir.name, "epg_cache"),
            "epg_cache_ttl_hours": 18,
            "download_retries": 1,
            "download_retry_backoff": 0.01,
        }
        gz_bytes = gzip.compress(self.SAMPLE_XML)
        mock_resp = MagicMock(status_code=200, content=gz_bytes)

        # 1. Cold download writes cache
        with patch("main.requests.get", return_value=mock_resp) as m_get:
            epg1 = iptv_main.download_and_parse_epg(cfg, base_dir=self.tmpdir.name)
            self.assertEqual(m_get.call_count, 1)
            self.assertIn("CCTV1", epg1)

        # 2. Warm cache hit makes 0 HTTP requests
        with patch("main.requests.get", side_effect=AssertionError("should not fetch")) as m_get:
            epg2 = iptv_main.download_and_parse_epg(cfg, base_dir=self.tmpdir.name)
            self.assertEqual(m_get.call_count, 0)
            self.assertIn("CCTV5+", epg2)

        # 3. Expire cache & simulate network error -> stale fallback succeeds
        cache_files = os.listdir(cfg["epg_cache_dir"])
        self.assertEqual(len(cache_files), 1)
        cpath = os.path.join(cfg["epg_cache_dir"], cache_files[0])
        old_ts = time.time() - 48 * 3600
        os.utime(cpath, (old_ts, old_ts))

        with patch("main.requests.get", side_effect=requests.exceptions.Timeout("down")):
            epg3 = iptv_main.download_and_parse_epg(cfg, base_dir=self.tmpdir.name)
            self.assertIn("CCTV5", epg3)

    def test_epg_match_prefers_semantic_id_and_preserves_plus(self):
        epg_data = iptv_main._parse_epg_xml_bytes(self.SAMPLE_XML, "https://epg.example/e.xml")
        channels = {
            "CCTV-1 综合": {"info": {"title": "CCTV-1 综合"}, "sources": ["http://a/1"]},
            "CCTV-5 体育": {"info": {"title": "CCTV-5 体育", "tvg-id": "CCTV-5+"}, "sources": ["http://a/5"]},
            "CCTV-5+ 体育赛事": {"info": {"title": "CCTV-5+ 体育赛事"}, "sources": ["http://a/5p"]},
        }
        iptv_main.match_channels_with_epg(channels, epg_data, {})
        self.assertEqual(channels["CCTV-1 综合"]["info"]["tvg-id"], "CCTV1")
        self.assertEqual(channels["CCTV-1 综合"]["info"]["tvg-logo"], "https://img.example/cctv1.png")
        self.assertEqual(channels["CCTV-5 体育"]["info"]["tvg-id"], "CCTV5")
        self.assertEqual(channels["CCTV-5+ 体育赛事"]["info"]["tvg-id"], "CCTV5+")


class TestCircuitBreaker(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.output_path = os.path.join(self.tmpdir.name, "iptv_collection.m3u")
        self.cfg = {"backup_format": "extburl", "shrink_circuit_breaker_ratio": 0.2}

    def tearDown(self):
        self.tmpdir.cleanup()

    def _make_channels(self, n):
        return [
            (f"CH-{i}", {"info": {"title": f"CH-{i}", "group-title": "央视"}, "sources": [f"http://h{i}/live.m3u8"]})
            for i in range(n)
        ]

    def test_shrink_over_20_percent_rejected_unless_allowed(self):
        # Initial 100 channels
        p1 = iptv_main.generate_m3u(self._make_channels(100), self.output_path, self.cfg)
        self.assertEqual(p1, self.output_path)
        self.assertEqual(iptv_main.count_m3u_channels(self.output_path), 100)

        # Drop to 70 (-30%) without --allow-shrink -> rejected
        p2 = iptv_main.generate_m3u(self._make_channels(70), self.output_path, self.cfg, allow_shrink=False)
        rejected = os.path.join(self.tmpdir.name, "iptv_collection.rejected.m3u")
        self.assertEqual(p2, rejected)
        self.assertTrue(os.path.exists(rejected))
        self.assertEqual(iptv_main.count_m3u_channels(self.output_path), 100)
        self.assertEqual(iptv_main.count_m3u_channels(rejected), 70)

        # Drop to 70 with --allow-shrink -> overwrites official
        p3 = iptv_main.generate_m3u(self._make_channels(70), self.output_path, self.cfg, allow_shrink=True)
        self.assertEqual(p3, self.output_path)
        self.assertEqual(iptv_main.count_m3u_channels(self.output_path), 70)


class TestFilterNormalizeAndGrouping(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open("/home/arjenzhou/iptv-sources/config.json", encoding="utf-8") as f:
            cls.cfg = json.load(f)
        cls.cmap = iptv_main._compile_name_map(cls.cfg)

    def test_filter_non_zh_en_and_shopping(self):
        dropped = [
            ("CGTN 法语", "央视频道", "CGTN法语"),
            ("RT Doc-Русский(俄语纪录)", "国际台", "RT07"),
            ("RT Français(法语)", "国际台", "RT03"),
            ("BBC Earth Czechia", "Documentary", "BBCEarth.uk@Czechia"),
            ("History (Hungary)", "Documentary", "History.hu@SD"),
            ("Eurosport 1 Germany", "Sports", "Eurosport1.fr@Germany"),
            ("FightBox Rossiya", "Sports", "FightBox.nl@Rossiya"),
            ("ESPN 5 Latin America", "Sports", "ESPN5LatinAmerica.us@South"),
            ("TNT Sports Premium ArgentinaHD", "Sports", "TNTSportsPremium.cl@ArgentinaHD"),
            ("Tigo Sports (Bolivia)", "Sports", "TigoSports.bo@SD"),
            ("Kanal Jadid", "General", "KanalJadid.uk@SD"),
            ("Canaf54 TV", "General", "Canaf54TV.uk@SD"),
            ("MTV (Japan)", "Entertainment", "MTV.jp@SD"),
            ("Gugbang TV", "News", "GugbangTV.kr@SD"),
            ("浙江好易购", "地方台", ""),
            ("GS My Shop", "Shop", "GSMyShop.kr@SD"),
            ("半岛新闻", "国际台", ""),
            # 新增精简过滤：纯网课/少民语言卫视、卖药台、解说台、孤儿台
            ("CETV-2", "卫视频道", ""),
            ("CETV-4", "卫视频道", ""),
            ("山东教育卫视", "卫视频道", ""),
            ("安多卫视", "卫视频道", ""),
            ("延边卫视", "卫视频道", ""),
            ("大立电视", "港澳台", "Dali TV"),
            ("解说_阿良说剧", "解说频道", ""),
            ("解说_越哥说电影", "解说频道", ""),
            ("新闻综合", "地方频道", ""),
            ("延边-2", "吉林频道", ""),
        ]
        for title, grp, tid in dropped:
            self.assertIsNone(
                iptv_main.classify_channel(title, grp, tid),
                f"Expected {title!r} to be filtered out",
            )

    def test_normalization_and_classification(self):
        cases = [
            ("CGNT 新闻频道", "央视台", "CGTN", "央视"),
            ("CGNT 记录频道", "央视台", "CGTN 纪录", "纪录"),
            ("CCTV-梨园", "🇨🇳IPV4线路", "梨园频道", "特色"),
            ("CCTV-游戏风云", "🇨🇳IPV4线路", "游戏风云", "特色"),
            ("CCTV-中国天气", "🇨🇳IPV4线路", "中国天气", "特色"),
            ("CETV-1", "卫视频道", "CETV-1", "特色"),
            ("快乐垂钓", "数字频道", "快乐垂钓", "特色"),
            ("四海钓鱼", "数字频道", "四海钓鱼", "特色"),
            ("武术世界", "数字频道", "武术世界", "特色"),
            ("第一财经", "上海频道", "第一财经", "特色"),
            ("华数魅力时尚", "数字频道", "华数魅力时尚", "特色"),
            ("重庆汽摩", "地方频道", "重庆汽摩", "特色"),
            ("湖南金鹰纪实", "湖南频道", "金鹰纪实", "纪录"),
            ("哈哈炫动", "数字频道", "哈哈炫动", "少儿"),
            ("哆啦A梦", "儿童频道", "哆啦A梦", "轮播"),
            ("灌篮高手", "儿童频道", "灌篮高手", "轮播"),
            ("电影_周星星", "电影", "周星驰电影", "轮播"),
            ("周星驰", "电影", "周星驰电影", "轮播"),
            ("刘德华", "电影", "刘德华电影", "轮播"),
            ("电影_刘德华", "电影", "刘德华电影", "轮播"),
            ("电影_喜剧专场", "电影", "喜剧专场", "轮播"),
            ("电影_盗墓", "电影", "盗墓电影", "轮播"),
            ("电影_古墓系列", "电影", "盗墓电影", "轮播"),
            ("电影_动作电影", "电影", "动作片", "轮播"),
            ("电影_赛车", "电影", "赛车", "轮播"),
            ("我的体育老师", "电视剧", "我的体育老师", "轮播"),
            ("动作电影", "NewTV", "CHC动作电影", "影视"),
            ("CHC动作电影", "数字频道", "CHC动作电影", "影视"),
            ("HBO", "港澳台", "HBO", "影视"),
            ("HBO强档巨献", "港澳台", "HBO强档巨献", "影视"),
            ("东森电影台", "港澳台", "东森电影台", "影视"),
            ("纬来电影台", "港澳台", "纬来电影台", "影视"),
            ("上虞文化影院", "地方频道", "上虞文化影院", "地方台"),
            ("东阳影视生活", "电影频道", "东阳影视生活", "地方台"),
            ("余杭未来E", "地方频道", "余杭未来", "地方台"),
            ("青田电视", "浙江频道", "青田电视台", "地方台"),
            ("广州南国都市", "地方台", "南国都市", "地方台"),
            ("延边汉语综合", "吉林频道", "延边汉语综合", "地方台"),
            ("ESPN 2", "Sports", "ESPN 2", "体育"),
            ("Real Madrid TV English", "Sports", "Real Madrid TV English", "体育"),
            ("CNN", "国际台", "CNN", "国际"),
            ("新加坡国际", "国际台", "CNA 新加坡新闻", "国际"),
            ("RT News(英语国际)", "国际台", "RT News", "国际"),
        ]
        for raw, grp, exp_title, exp_cat in cases:
            norm = iptv_main.normalize_channel_name(raw, self.cfg, self.cmap)
            self.assertEqual(norm, exp_title, f"Normalize {raw!r} -> got {norm!r}")
            cat = iptv_main.classify_channel(norm, grp, "")
            self.assertEqual(cat, exp_cat, f"Classify {norm!r} ({grp!r}) -> got {cat!r}")

    def test_intra_category_sorting_priorities(self):
        self.assertEqual(
            self.cfg["categories"],
            ["央视", "卫视", "体育", "影视", "港澳台", "纪录", "少儿", "特色", "国际", "轮播", "地方台"],
        )

        # 央视：CCTV-1..17 在 4K/8K 之前
        cctv_sorted = sorted(
            ["CCTV-4K 超高清", "CCTV-10 科教", "CCTV-4 中文国际", "CGTN", "CCTV 世界地理"],
            key=lambda x: iptv_main._intra_category_sort_key("央视", x),
        )
        self.assertEqual(cctv_sorted, ["CCTV-4 中文国际", "CCTV-10 科教", "CCTV-4K 超高清", "CGTN", "CCTV 世界地理"])

        # 影视：HBO -> CHC -> 港台电影 -> 华数/东方 -> 省级影视
        movie_sorted = sorted(
            ["浙江影视", "东方影视", "纬来电影台", "CHC家庭影院", "HBO强档巨献", "HBO", "CHC动作电影", "东森电影台"],
            key=lambda x: iptv_main._intra_category_sort_key("影视", x),
        )
        self.assertEqual(
            movie_sorted,
            ["HBO", "HBO强档巨献", "CHC动作电影", "CHC家庭影院", "东森电影台", "纬来电影台", "东方影视", "浙江影视"],
        )

        # 港澳台：凤凰 -> 香港 -> 台湾
        hktw_sorted = sorted(
            ["TVBS亚洲台", "TVBS新闻台", "ViuTV", "凤凰卫视资讯台", "凤凰卫视中文台", "TVBPlus", "台视"],
            key=lambda x: iptv_main._intra_category_sort_key("港澳台", x),
        )
        self.assertEqual(
            hktw_sorted,
            ["凤凰卫视中文台", "凤凰卫视资讯台", "TVBPlus", "ViuTV", "TVBS新闻台", "TVBS亚洲台", "台视"],
        )

        # 少儿：五大卡通 -> 数字动画 -> 省市少儿
        kids_sorted = sorted(
            ["浙江少儿", "华数动画", "优漫卡通", "金鹰卡通", "动漫秀场", "卡酷少儿"],
            key=lambda x: iptv_main._intra_category_sort_key("少儿", x),
        )
        self.assertEqual(kids_sorted, ["金鹰卡通", "卡酷少儿", "优漫卡通", "动漫秀场", "华数动画", "浙江少儿"])

        # 国际：新闻置顶，音乐/教学置底
        intl_sorted = sorted(
            ["Clubland TV", "English Club TV", "RT News", "CNA 新加坡新闻", "CNN"],
            key=lambda x: iptv_main._intra_category_sort_key("国际", x),
        )
        self.assertEqual(intl_sorted[:3], ["CNN", "CNA 新加坡新闻", "RT News"])
        self.assertEqual(set(intl_sorted[3:]), {"Clubland TV", "English Club TV"})

        # 轮播：经典剧集 -> 明星电影 -> 类型电影 -> 经典动画
        carousel_sorted = sorted(
            ["灌篮高手", "功夫电影", "周星驰电影", "三国演义", "哆啦A梦", "喜剧专场"],
            key=lambda x: iptv_main._intra_category_sort_key("轮播", x),
        )
        self.assertEqual(carousel_sorted, ["三国演义", "周星驰电影", "功夫电影", "喜剧专场", "哆啦A梦", "灌篮高手"])

        # 地方台：直辖市/省级/省会 -> 普通地级市 -> 县区级
        local_sorted = sorted(
            ["上虞文化影院", "温州新闻综合", "崇明电视台", "江苏新闻", "北京新闻", "东阳影视生活", "浙江钱江都市"],
            key=lambda x: iptv_main._intra_category_sort_key("地方台", x),
        )
        self.assertEqual(local_sorted[:3], ["北京新闻", "浙江钱江都市", "江苏新闻"])
        self.assertEqual(local_sorted[3], "温州新闻综合")
        self.assertEqual(set(local_sorted[4:]), {"崇明电视台", "上虞文化影院", "东阳影视生活"})

    def test_core_channel_gets_3_sources_noncore_gets_2(self):
        sources_data = {
            "CCTV-1 综合": {
                "info": {"title": "CCTV-1 综合", "group-title": "央视频道"},
                "sources": [
                    {"url": "http://h1/1.m3u8", "valid": True, "latency": 0.5, "height": 1080},
                    {"url": "http://h2/1.m3u8", "valid": True, "latency": 0.8, "height": 1080},
                    {"url": "http://h3/1.m3u8", "valid": True, "latency": 1.0, "height": 1080},
                    {"url": "http://h4/1.m3u8", "valid": True, "latency": 1.2, "height": 1080},
                ],
            },
            "HBO": {
                "info": {"title": "HBO", "group-title": "港澳台"},
                "sources": [
                    {"url": "http://h1/hbo.m3u8", "valid": True, "latency": 0.5, "height": 1080},
                    {"url": "http://h2/hbo.m3u8", "valid": True, "latency": 0.8, "height": 1080},
                    {"url": "http://h3/hbo.m3u8", "valid": True, "latency": 1.0, "height": 1080},
                    {"url": "http://h4/hbo.m3u8", "valid": True, "latency": 1.2, "height": 1080},
                ],
            },
            "青田电视台": {
                "info": {"title": "青田电视台", "group-title": "地方频道"},
                "sources": [
                    {"url": "http://h1/q.m3u8", "valid": True, "latency": 0.5, "height": 720},
                    {"url": "http://h2/q.m3u8", "valid": True, "latency": 0.8, "height": 720},
                    {"url": "http://h3/q.m3u8", "valid": True, "latency": 1.0, "height": 720},
                ],
            },
        }
        organized = iptv_main.organize_channels(sources_data, self.cfg)
        self.assertEqual(len(organized["CCTV-1 综合"]["sources"]), 3)
        self.assertEqual(len(organized["HBO"]["sources"]), 3)
        self.assertEqual(len(organized["青田电视台"]["sources"]), 2)


class TestLocalEPGBuilder(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.out_dir = os.path.join(self.tmpdir.name, "output")
        self.cache_dir = os.path.join(self.tmpdir.name, "epg_cache")
        os.makedirs(self.out_dir, exist_ok=True)
        os.makedirs(self.cache_dir, exist_ok=True)
        # 固定时间点：2026-12-13 00:30:00 +0800 (2026-12-12 16:30:00 UTC)
        self.now_utc = datetime.datetime(2026, 12, 12, 16, 30, 0, tzinfo=datetime.timezone.utc)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_multi_source_best_selection_dedup_and_t2s_aliases(self):
        # 源1（过期/不覆盖当前时间且仅有少数节目，另含空节目频道）
        src1_xml = (
            '<?xml version="1.0" encoding="UTF-8"?><tv>'
            '<channel id="1"><display-name>CCTV1</display-name></channel>'
            '<channel id="9"><display-name>東森電影台</display-name></channel>'
            '<programme start="20261213080000 +0800" stop="20261213090000 +0800" channel="1">'
            '<title>过期源节目</title></programme>'
            '</tv>'
        ).encode("utf-8")

        # 源2（覆盖当前时刻 00:30 + 今日与明日完整节目 + 繁体/别名 + 重复条目去重）
        src2_xml = gzip.compress((
            '<?xml version="1.0" encoding="UTF-8"?><tv>'
            '<channel id="5001"><display-name>CCTV-1 综合</display-name><icon src="https://img.example/c1.png"/></channel>'
            '<channel id="5002"><display-name>CCTV5+</display-name></channel>'
            '<channel id="5003"><display-name>HBO 強檔鉅獻</display-name></channel>'
            '<channel id="5004"><display-name>緯來電影台</display-name></channel>'
            '<channel id="5005"><display-name>東森電影台</display-name></channel>'
            '<channel id="5006"><display-name>鳳凰衛視中文台</display-name></channel>'
            '<channel id="5007"><display-name>無線衛星新聞台</display-name></channel>'
            # CCTV1 覆盖当前时刻（含一条完全重复条目用于验证去重）+ 明日节目 + 窗口外过期节目
            '<programme start="20261212233000 +0800" stop="20261213010000 +0800" channel="5001"><title>午夜新闻</title></programme>'
            '<programme start="20261212233000 +0800" stop="20261213010000 +0800" channel="5001"><title>午夜新闻</title></programme>'
            '<programme start="20261213070000 +0800" stop="20261213080000 +0800" channel="5001"><title>朝闻天下</title></programme>'
            '<programme start="20261214070000 +0800" stop="20261214080000 +0800" channel="5001"><title>明日朝闻</title></programme>'
            '<programme start="20261201070000 +0800" stop="20261201080000 +0800" channel="5001"><title>超期节目</title></programme>'
            # CCTV5+
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5002"><title>网球赛事</title></programme>'
            # HBO强档巨献（繁体轉简匹配）
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5003"><title>大片联播</title></programme>'
            # 纬来电影台
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5004"><title>港片精选</title></programme>'
            # 东森电影台
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5005"><title>动作电影</title></programme>'
            # 凤凰卫视中文台
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5006"><title>凤凰早班车</title></programme>'
            # 无线新闻
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="5007"><title>深宵新闻报道</title></programme>'
            '</tv>'
        ).encode("utf-8"))

        url1 = "https://epg1.example/a.xml"
        url2 = "https://epg2.example/b.xml.gz"

        def fake_get(url, **kwargs):
            if url == url1:
                return MagicMock(status_code=200, content=src1_xml)
            return MagicMock(status_code=200, content=src2_xml)

        channels = [
            {"title": "CCTV-1 综合", "tvg-name": "CCTV-1 综合", "group-title": "央视"},
            {"title": "CCTV-5+ 体育赛事", "tvg-name": "CCTV-5+ 体育赛事", "group-title": "体育"},
            {"title": "HBO强档巨献", "tvg-name": "HBO强档巨献", "group-title": "影视"},
            {"title": "纬来电影台", "tvg-name": "纬来电影台", "group-title": "影视"},
            {"title": "东森电影台", "tvg-name": "东森电影台", "group-title": "影视"},
            {"title": "凤凰卫视中文台", "tvg-name": "凤凰卫视中文台", "group-title": "港澳台"},
            {"title": "无线新闻", "tvg-name": "无线新闻", "group-title": "港澳台"},
        ]
        cfg = {
            "epg_urls": [url1, url2],
            "epg_cache_dir": self.cache_dir,
            "epg_cache_ttl_hours": 4,
            "download_retries": 0,
        }

        with patch("epg_builder.requests.get", side_effect=fake_get):
            res = epg_builder.build_epg_for_channels(
                channels,
                cfg,
                base_dir=self.tmpdir.name,
                output_dir=self.out_dir,
                now_utc=self.now_utc,
            )

        self.assertTrue(res["written"])
        self.assertEqual(res["matched_channels"], 7)
        self.assertEqual(res["playing_now_channels"], 7)

        # 检查回写到频道列表的 canonical tvg-id 与 XML <channel id> 100% 一致（且无 + 等特殊符号）
        by_title = {c["title"]: c for c in channels}
        self.assertEqual(by_title["CCTV-1 综合"]["tvg-id"], "CCTV1")
        self.assertEqual(by_title["CCTV-1 综合"]["tvg-logo"], "https://img.example/c1.png")
        self.assertEqual(by_title["CCTV-5+ 体育赛事"]["tvg-id"], "CCTV5PLUS")
        self.assertEqual(by_title["HBO强档巨献"]["tvg-id"], "HBO强档巨献")
        self.assertEqual(by_title["纬来电影台"]["tvg-id"], "纬来电影台")
        self.assertEqual(by_title["东森电影台"]["tvg-id"], "东森电影台")

        # 检查 epg.xml 与 epg.xml.gz 内容一致，且只选了单一最优源、多 display-name 齐全、超期和重复已清理
        with open(res["epg_xml_path"], "rb") as f:
            xml_bytes = f.read()
        with gzip.open(res["epg_gz_path"], "rb") as f:
            gz_bytes = f.read()
        self.assertEqual(xml_bytes, gz_bytes)

        root = ET.fromstring(xml_bytes)
        ch_map = {
            el.get("id"): [dn.text for dn in el.findall("display-name")]
            for el in root.findall("channel")
        }
        self.assertEqual(set(ch_map.keys()), {c["tvg-id"] for c in channels})
        # CCTV1 多 display-name 同时包含显示名、简名与 canonical id
        self.assertIn("CCTV-1 综合", ch_map["CCTV1"])
        self.assertIn("CCTV-1", ch_map["CCTV1"])
        self.assertIn("CCTV1", ch_map["CCTV1"])
        # CCTV5PLUS 同时输出多种 display-name，id 不含 '+'
        self.assertIn("CCTV-5+ 体育赛事", ch_map["CCTV5PLUS"])
        self.assertIn("CCTV5+", ch_map["CCTV5PLUS"])
        self.assertIn("CCTV-5+", ch_map["CCTV5PLUS"])
        self.assertIn("CCTV5PLUS", ch_map["CCTV5PLUS"])
        # HBO强档巨献 多 display-name 包含 HBO Hits 别名
        self.assertIn("HBO强档巨献", ch_map["HBO强档巨献"])
        self.assertIn("HBO Hits", ch_map["HBO强档巨献"])
        # 凤凰卫视中文台 多 display-name 包含凤凰中文简名
        self.assertIn("凤凰卫视中文台", ch_map["凤凰卫视中文台"])
        self.assertIn("凤凰中文", ch_map["凤凰卫视中文台"])

        # CCTV1 节目仅来自最优源2（不含过期源1的"过期源节目"，不含超期节目，且重复项已去重）
        c1_titles = [
            p.find("title").text
            for p in root.findall("programme")
            if p.get("channel") == "CCTV1"
        ]
        self.assertEqual(c1_titles, ["午夜新闻", "朝闻天下", "明日朝闻"])

    def test_single_local_x_tvg_url_and_m3u_generation(self):
        xml_bytes = (
            '<?xml version="1.0" encoding="UTF-8"?><tv>'
            '<channel id="CCTV1"><display-name>CCTV1</display-name></channel>'
            '<programme start="20261213000000 +0800" stop="20261213020000 +0800" channel="CCTV1">'
            '<title>新闻联播重播</title></programme>'
            '</tv>'
        ).encode("utf-8")
        m3u_path = os.path.join(self.out_dir, "iptv_collection.m3u")
        cfg = {
            "backup_format": "extburl",
            "local_epg_url": "http://192.168.6.41:8080/iptv/epg.xml.gz",
            "epg_urls": ["https://epg.example/a.xml"],
            "epg_cache_dir": self.cache_dir,
            "epg_cache_ttl_hours": 4,
            "download_retries": 0,
        }
        sorted_channels = [
            ("CCTV-1 综合", {"info": {"title": "CCTV-1 综合", "tvg-name": "CCTV-1 综合", "group-title": "央视"}, "sources": ["http://a/1.m3u8"]}),
        ]

        with patch("epg_builder.requests.get", return_value=MagicMock(status_code=200, content=xml_bytes)):
            iptv_main.generate_m3u(sorted_channels, m3u_path, cfg, allow_shrink=True)

        with open(m3u_path, "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
        self.assertEqual(lines[0], '#EXTM3U x-tvg-url="http://192.168.6.41:8080/iptv/epg.xml.gz"')
        self.assertIn('tvg-id="CCTV1"', lines[1])
        self.assertTrue(os.path.exists(os.path.join(self.out_dir, "epg.xml")))
        self.assertTrue(os.path.exists(os.path.join(self.out_dir, "epg.xml.gz")))

    def test_all_sources_fail_preserves_existing_epg_files(self):
        xml_path = os.path.join(self.out_dir, "epg.xml")
        gz_path = os.path.join(self.out_dir, "epg.xml.gz")
        sentinel_xml = b'<?xml version="1.0" encoding="UTF-8"?><tv><channel id="KEEP"/></tv>'
        sentinel_gz = gzip.compress(sentinel_xml)
        with open(xml_path, "wb") as f:
            f.write(sentinel_xml)
        with open(gz_path, "wb") as f:
            f.write(sentinel_gz)

        cfg = {
            "epg_urls": ["https://down1.example/a.xml", "https://down2.example/b.xml.gz"],
            "epg_cache_dir": self.cache_dir,
            "epg_cache_ttl_hours": 4,
            "download_retries": 0,
        }
        channels = [{"title": "CCTV-1 综合", "tvg-name": "CCTV-1 综合", "group-title": "央视"}]

        with patch("epg_builder.requests.get", side_effect=requests.exceptions.Timeout("network down")):
            res = epg_builder.build_epg_for_channels(
                channels,
                cfg,
                base_dir=self.tmpdir.name,
                output_dir=self.out_dir,
                now_utc=self.now_utc,
            )

        self.assertFalse(res["written"])
        with open(xml_path, "rb") as f:
            self.assertEqual(f.read(), sentinel_xml)
        with open(gz_path, "rb") as f:
            self.assertEqual(f.read(), sentinel_gz)

    def test_sync_m3u_epg_fields_updates_header_and_tvg_id_safely(self):
        m3u_path = os.path.join(self.out_dir, "iptv_collection.m3u")
        original = (
            '#EXTM3U x-tvg-url="https://a.example/1.xml,https://b.example/2.xml"\n'
            '#EXTINF:-1 tvg-name="HBO强档巨献" group-title="影视",HBO强档巨献\n'
            'http://stream.example/hbo.m3u8\n'
            '#EXTBURL:http://backup.example/hbo.m3u8\n'
        )
        with open(m3u_path, "w", encoding="utf-8") as f:
            f.write(original)

        changed = epg_builder.sync_m3u_epg_fields(
            m3u_path,
            {"HBO强档巨献": "HBO强档巨献"},
            {"HBO强档巨献": "https://img.example/hbo.png"},
            local_epg_url="http://192.168.6.41:8080/iptv/epg.xml.gz",
        )
        self.assertTrue(changed)
        with open(m3u_path, "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
        self.assertEqual(lines[0], '#EXTM3U x-tvg-url="http://192.168.6.41:8080/iptv/epg.xml.gz"')
        self.assertIn('tvg-id="HBO强档巨献"', lines[1])
        self.assertIn('tvg-logo="https://img.example/hbo.png"', lines[1])
        self.assertEqual(lines[2], "http://stream.example/hbo.m3u8")
        self.assertEqual(lines[3], "#EXTBURL:http://backup.example/hbo.m3u8")

    def test_auto_anchor_timezone_calibration_without_hardcoded_domains(self):
        # 任意未写死域名的假 UTC 源：通过 19:00 新闻联播 / 18:30 六点半新闻锚点自动识别为 +0800；
        # 真 UTC 源：通过 News On The Hour 1000 @ 02:00 +0000 锚点自动确认为标准 UTC，不做错误偏移。
        fake_utc_url = "https://arbitrary-epg.example/feed_a.xml"
        true_utc_url = "https://arbitrary-epg.example/feed_b.xml"

        fake_xml = (
            '<?xml version="1.0" encoding="UTF-8"?><tv>'
            '<channel id="c1"><display-name>CCTV1</display-name></channel>'
            '<channel id="c5"><display-name>CCTV-5 体育</display-name></channel>'
            '<channel id="jade"><display-name>翡翠台</display-name></channel>'
            '<programme start="20261212190000 +0000" stop="20261212193000 +0000" channel="c1"><title>新闻联播</title></programme>'
            '<programme start="20261212183000 +0000" stop="20261212185500 +0000" channel="jade"><title>六點半新聞報道[粵]</title></programme>'
            '<programme start="20261212230000 +0000" stop="20261213010600 +0000" channel="c5">'
            '<title>英超第15轮 利物浦-利兹联</title></programme>'
            '</tv>'
        ).encode("utf-8")
        true_xml = (
            '<?xml version="1.0" encoding="UTF-8"?><tv>'
            '<channel id="phx"><display-name>Phoenix Chinese</display-name></channel>'
            '<channel id="HBO.hk"><display-name>HK - HBO</display-name></channel>'
            '<programme start="20261212020000 +0000" stop="20261212030000 +0000" channel="phx"><title>News On The Hour 1000</title></programme>'
            '<programme start="20261212070000 +0000" stop="20261212080000 +0000" channel="phx"><title>News On The Hour 1500</title></programme>'
            '<programme start="20261212160000 +0000" stop="20261212180000 +0000" channel="HBO.hk"><title>Wanted</title></programme>'
            '</tv>'
        ).encode("utf-8")

        def fake_get(url, **kwargs):
            return MagicMock(status_code=200, content=fake_xml if url == fake_utc_url else true_xml)

        channels = [
            {"title": "CCTV-5 体育", "tvg-name": "CCTV-5 体育", "group-title": "体育"},
            {"title": "HBO", "tvg-name": "HBO", "group-title": "影视"},
        ]
        cfg = {
            "epg_urls": [fake_utc_url, true_utc_url],
            "epg_cache_dir": self.cache_dir,
            "epg_cache_ttl_hours": 4,
            "download_retries": 0,
        }
        with patch("epg_builder.requests.get", side_effect=fake_get):
            res = epg_builder.build_epg_for_channels(
                channels,
                cfg,
                base_dir=self.tmpdir.name,
                output_dir=self.out_dir,
                now_utc=self.now_utc,
            )

        self.assertTrue(res["written"])
        self.assertEqual(res["playing_now_channels"], 2)
        root = ET.parse(res["epg_xml_path"]).getroot()
        progs = {p.get("channel"): (p.get("start"), p.get("stop"), p.find("title").text) for p in root.findall("programme")}
        self.assertEqual(progs["CCTV5"], ("20261212230000 +0800", "20261213010600 +0800", "英超第15轮 利物浦-利兹联"))
        self.assertEqual(progs["HBO"], ("20261213000000 +0800", "20261213020000 +0800", "Wanted"))

    def test_systemic_carousel_guard_blocks_leaks_into_live_categories(self):
        # 1. 纯 YY/虎牙/轮播流 URL 即使标题含体育/纪录/少儿词，也必须归入轮播
        self.assertEqual(
            iptv_main.classify_channel("任意篮球纪录片", "纪录片", "", urls=["https://mursor.ottiptv.cc/yy/123456"]),
            "轮播",
        )
        self.assertEqual(
            iptv_main.classify_channel("喜羊羊与灰太狼", "儿童频道", "", urls=["https://live.metshop.top/huya/23865080"]),
            "轮播",
        )
        # 2. 带季/部标识的单部剧集/纪录片以及经典剧场归入轮播
        self.assertEqual(iptv_main.classify_channel("老广的味道第3季-美食纪录片", "纪录片", ""), "轮播")
        self.assertEqual(iptv_main.classify_channel("舌尖上的中国第一季", "纪录片", ""), "轮播")
        self.assertEqual(iptv_main.classify_channel("水浒传", "🏛经典剧场", ""), "轮播")
        self.assertEqual(iptv_main.classify_channel("闯关东", "🏛经典剧场", ""), "轮播")
        # 3. 正经广播台不受影响
        self.assertEqual(iptv_main.classify_channel("CHC影迷电影", "电影", ""), "影视")
        self.assertEqual(iptv_main.classify_channel("CCTV-5 体育", "央视", ""), "体育")
        self.assertEqual(iptv_main.classify_channel("浙江少儿", "儿童频道", ""), "少儿")


if __name__ == "__main__":
    unittest.main(verbosity=2)
