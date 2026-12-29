#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AI 动态抓取复刻流水线（参照 ByteDance-AI-News 交接指南重建）

阶段：
  fetch    抓取 RSS/Atom -> 时间窗过滤 -> 去重 -> outputs/raw-*.json
  filter   模型相关性初筛（批量） -> outputs/filtered_news.json
  daily    初筛 + 深度改写 -> outputs/daily-YYYY-MM-DD.md（仿 Mix AI News 日报）
  weekly   初筛 + 同事件聚合 + 周选 -> outputs/weekly/第N周-*.md（仿 AI行业周动态）
  all      daily + weekly

凭证（不落盘、不打印）：
  环境变量 ARK_API_KEY > --key-file > ../ark_key.txt > ./ark_key.txt
模型：
  可用环境变量 ARK_MODEL 或 --model 覆盖；默认 DeepSeek V4.1 Flash 12.14。
"""

import argparse
import datetime as dt
import html
import json
import os
import re
import ssl
import subprocess
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "outputs"
CA_BUNDLE = "/etc/ssl/cert.pem"
ARK_URL = "https://ark.cn-beijing.volces.com/api/v3/responses"
DEFAULT_MODEL = "deepseek-v4-1-flash-1214-261214"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
CST = dt.timezone(dt.timedelta(hours=8))

CATEGORIES = ["内容行业动态", "AI行业动态", "行业观点", "产品发布"]

# ---------------------------------------------------------------- HTTP / RSS

def _ssl_ctx():
    if os.path.exists(CA_BUNDLE):
        return ssl.create_default_context(cafile=CA_BUNDLE)
    return ssl.create_default_context()


def http_get(url, timeout=25, force_curl=False):
    """优先 urllib（系统 CA），失败/反爬时回退 curl（SecureTransport）。"""
    def _curl():
        p = subprocess.run(
            ["curl", "-sSL", "-m", str(timeout), "-A", UA,
             "-H", "Accept: application/rss+xml,application/atom+xml,application/xml,text/xml,*/*",
             url],
            capture_output=True, timeout=timeout + 5)
        if p.returncode == 0 and p.stdout:
            return p.stdout
        raise RuntimeError(f"curl rc={p.returncode}: {p.stderr.decode('utf-8', 'ignore')[:200]}")

    if force_curl:
        return _curl()
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "application/rss+xml,application/atom+xml,application/xml,text/xml,*/*",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx()) as r:
            return r.read()
    except Exception:
        return _curl()


_INVALID_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def _clean_text(s, limit=None):
    if not s:
        return ""
    s = html.unescape(s)
    s = _TAG.sub(" ", s)
    s = _WS.sub(" ", s).strip()
    return s[:limit] if limit else s


def _parse_date(s):
    if not s:
        return None
    s = re.sub(r"\s+", " ", s.strip())
    # RFC822（多数 RSS）
    try:
        d = parsedate_to_datetime(s)
        if d.tzinfo is None:
            d = d.replace(tzinfo=dt.timezone.utc)
        return d.astimezone(dt.timezone.utc)
    except Exception:
        pass
    # ISO8601（Atom）
    try:
        d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=dt.timezone.utc)
        return d.astimezone(dt.timezone.utc)
    except Exception:
        pass
    # 36氪等：2026-12-28 17:50:53 +0800
    for fmt in ("%Y-%m-%d %H:%M:%S %z", "%Y-%m-%d %H:%M:%S%z",
                "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            d = dt.datetime.strptime(s, fmt)
            if d.tzinfo is None:
                d = d.replace(tzinfo=CST)
            return d.astimezone(dt.timezone.utc)
        except Exception:
            continue
    return None


def _ns_local(tag):
    return tag.split("}", 1)[-1]


def _cdata_or_text(block, tag):
    m = re.search(rf"<{tag}[^>]*>(.*?)</{tag}>", block, re.S | re.I)
    if not m:
        return ""
    val = m.group(1)
    cm = re.search(r"<!\[CDATA\[(.*?)\]\]>", val, re.S)
    if cm:
        val = cm.group(1)
    return html.unescape(val).strip()


def _regex_parse_items(text, source_name, source_url, lang, focus):
    """整份 XML 损坏（描述里有非法字符/未转义符号）时，逐条正则抽取。"""
    items = []
    blocks = re.findall(r"<item\b[^>]*>(.*?)</item>", text, re.S | re.I)
    if not blocks:
        blocks = re.findall(r"<entry\b[^>]*>(.*?)</entry>", text, re.S | re.I)
    for b in blocks:
        title = _clean_text(_cdata_or_text(b, "title"))
        link = _cdata_or_text(b, "link")
        if not link:  # Atom: <link href="...">
            m = re.search(r'<link[^>]+href="([^"]+)"', b)
            link = m.group(1) if m else ""
        pub = (_cdata_or_text(b, "pubDate") or _cdata_or_text(b, "published")
               or _cdata_or_text(b, "updated") or _cdata_or_text(b, "date"))
        desc = (_cdata_or_text(b, "encoded") or _cdata_or_text(b, "description")
                or _cdata_or_text(b, "summary") or _cdata_or_text(b, "content"))
        desc = _clean_text(desc, 1200)
        if not link:
            continue
        items.append(_mk_item(title, link, pub, desc, source_name, source_url, lang, focus))
    return items


def parse_feed(raw, source_name, source_url, lang, focus):
    text = _INVALID_XML.sub(" ", raw.decode("utf-8", "ignore"))
    root = None
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        regex_items = _regex_parse_items(text, source_name, source_url, lang, focus)
        if regex_items:
            return regex_items, None
        return [], f"{source_name}: XML 解析失败（可能是反爬 HTML）"

    items = []
    # RSS 2.0
    for it in root.iter("item"):
        title = link = pub = desc = ""
        for ch in it:
            t = _ns_local(ch.tag)
            if t == "title":
                title = _clean_text(ch.text)
            elif t == "link":
                link = (ch.text or "").strip()
            elif t in ("pubDate", "date"):
                pub = ch.text or ""
            elif t in ("description", "encoded"):
                desc = _clean_text(ch.text, 1200)
        if not link:
            continue
        items.append(_mk_item(title, link, pub, desc, source_name, source_url, lang, focus))

    # Atom
    for entry in root.iter():
        if _ns_local(entry.tag) != "entry":
            continue
        title = link = pub = desc = ""
        for ch in entry:
            t = _ns_local(ch.tag)
            if t == "title":
                title = _clean_text(ch.text)
            elif t == "link" and not link:
                href = ch.attrib.get("href", "")
                if href and ch.attrib.get("rel", "alternate") == "alternate":
                    link = href
            elif t in ("published", "updated", "date") and not pub:
                pub = ch.text or ""
            elif t in ("summary", "content") and not desc:
                desc = _clean_text(ch.text, 1200)
        if not link:
            continue
        items.append(_mk_item(title, link, pub, desc, source_name, source_url, lang, focus))
    return items, None


def _mk_item(title, link, pub, desc, source_name, source_url, lang, focus):
    return {
        "title": title,
        "url": link.strip(),
        "published_utc": (_parse_date(pub).isoformat() if _parse_date(pub) else None),
        "summary": desc,
        "source": source_name,
        "source_feed": source_url,
        "lang": lang,
        "focus": focus,
    }


def _norm_title(t):
    return re.sub(r"[\s\W_]+", "", t.lower(), flags=re.UNICODE)[:80]


def fetch_all(sources, cutoff_utc, max_items=0):
    all_items, errors = [], []

    def _one(src):
        if not src.get("enabled", True):
            return None
        try:
            raw = http_get(src["url"])
            items, err = parse_feed(raw, src["name"], src["url"],
                                    src.get("lang", ""), src.get("focus", ""))
            # urllib 可能拿到反爬 HTML：用 curl（不同 TLS 指纹）重试一次
            if err and ("反爬" in err or "XML" in err):
                raw2 = http_get(src["url"], force_curl=True)
                items2, err2 = parse_feed(raw2, src["name"], src["url"],
                                          src.get("lang", ""), src.get("focus", ""))
                if not err2:
                    items, err = items2, None
            if err:
                errors.append(err)
            return items
        except Exception as e:
            errors.append(f"{src['name']}: {e}")
            return []

    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_one, sources):
            if res:
                all_items.extend(res)

    # 时间窗
    kept = []
    undated = 0
    for it in all_items:
        d = _parse_date(it["published_utc"]) if it["published_utc"] else None
        if d is None:
            undated += 1
            continue
        if d >= cutoff_utc:
            it["published_utc"] = d.isoformat()
            kept.append(it)

    # 去重：全局 URL 去重；同源内标题去重。
    # 注意：不同源对同一事件的报道必须保留（如 36氪主feed 已含快讯），
    # 跨源聚合交给周报阶段的 LLM，以产出“多来源”条目。
    seen_url, seen_src_title, deduped = set(), set(), []
    for it in kept:
        u = it["url"].split("?")[0].rstrip("/")
        k = _norm_title(it["title"])
        src_key = (it["source"], k)
        if u in seen_url or (k and src_key in seen_src_title):
            continue
        seen_url.add(u)
        if k:
            seen_src_title.add(src_key)
        deduped.append(it)

    deduped.sort(key=lambda x: x["published_utc"], reverse=True)
    if max_items:
        deduped = deduped[:max_items]
    return deduped, errors, undated


# ---------------------------------------------------------------- Ark LLM

def load_api_key(key_file=None):
    key = os.environ.get("ARK_API_KEY", "").strip()
    if key:
        return key
    for p in [key_file, ROOT / "ark_key.txt", ROOT.parent / "ark_key.txt"]:
        if p and Path(p).exists():
            k = Path(p).read_text().strip()
            if k:
                return k
    raise SystemExit("未找到 ARK API Key：设置 ARK_API_KEY 或提供 --key-file（默认查找 ../ark_key.txt）")


def ark_chat(key, model, prompt, max_tokens=8000, temperature=0.2, retries=2):
    body = json.dumps({
        "model": model,
        "input": prompt,
        "thinking": {"type": "disabled"},
        "max_output_tokens": max_tokens,
        "temperature": temperature,
    }).encode()
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(ARK_URL, data=body, headers={
                "Authorization": f"Bearer {key}",
                "Content-Type": "application/json",
            })
            with urllib.request.urlopen(req, timeout=180, context=_ssl_ctx()) as r:
                d = json.load(r)
            text = "".join(
                c.get("text", "")
                for block in d.get("output", [])
                for c in block.get("content", [])
                if c.get("type") in ("output_text", "text")
            )
            if not text and d.get("output_text"):
                text = d["output_text"]
            if not text.strip():
                raise RuntimeError(f"空输出: {json.dumps(d)[:300]}")
            return text, d.get("usage", {})
        except Exception as e:
            last = e
            wait = 3 * (attempt + 1)
            import traceback
            print(f"  [LLM 重试 {attempt + 1}/{retries + 1}] {str(e)[:160]}", file=sys.stderr)
            traceback.print_exc()
            time.sleep(wait)
    raise RuntimeError(f"Ark 调用失败: {last}")


def extract_json(text):
    t = text.strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    try:
        return json.loads(t)
    except Exception:
        m = re.search(r"[\[{].*[\}\]]", t, re.S)
        if m:
            return json.loads(m.group(0))
        raise


_STRICT_SUFFIX = "\n\n再次强调：只输出一个合法 JSON 对象，不要输出 Markdown 代码块、注释或任何解释；字符串内的引号必须转义。"


def llm_json(key, model, prompt, max_tokens, label, attempts=3):
    """调用模型并解析 JSON；解析失败时带严格后缀重试。"""
    last_text = ""
    usage = {}
    for attempt in range(attempts):
        cur_prompt = prompt if attempt == 0 else prompt + _STRICT_SUFFIX
        text, usage = ark_chat(key, model, cur_prompt, max_tokens=max_tokens)
        last_text = text
        try:
            return extract_json(text), usage
        except Exception as e:
            print(f"  [{label}] JSON 解析失败（第 {attempt + 1}/{attempts} 次）: {str(e)[:120]}",
                  file=sys.stderr)
            if attempt == attempts - 1:
                print(f"  原文前 800 字：\n{text[:800]}", file=sys.stderr)
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"[{label}] 连续 {attempts} 次未返回合法 JSON")


FILTER_PROMPT = """你是字节跳动 AI 战略情报编辑，负责从科技媒体 RSS 中筛选值得进入《AI 行业日报/周动态》的资讯。

【保留范围】
1. 大模型：新模型发布、能力/ benchmark、开源、技术突破、安全研究；
2. AI 硬件：芯片/算力、机器人、具身智能、世界模型、AI 手机/眼镜/PC、智能汽车；
3. AI 公司与商业：融资、并购、财报、营收、IPO、重大战略与人事；
4. 内容产业：短视频/短剧/漫剧/网文/影视/游戏/社交平台的 AI 相关动态与行业数据；
5. AI 行业观点：权威人物访谈、研究报告、监管政策、产业趋势判断；
6. 新产品：重要 AI 产品/工具上线（Product Hunt 等）。
【丢弃】与 AI 无关的泛财经/社会/体育娱乐新闻、纯促销软文、重复通稿、无实质信息的快讯；
以及没有任何具体事实、只有标题党/活动预告/“点击查看原文/精选内容”等引流信息的条目。
【分类】只能取：{cats}

下面是候选资讯（编号|媒体|标题|摘要）：
{items}

只输出 JSON，不要解释，格式：
{{"results":[{{"id":0,"keep":true,"category":"AI行业动态","why":"一句话理由"}}]}}
id 必须与上面编号一致；每条都要给结论。"""

ANALYZE_PROMPT = """你是资深 AI 行业编辑。把下面每条资讯改写为中文日报条目。要求：
1. title：20-40 字，客观陈述核心事件，保留关键公司/数字，不要感叹号和营销词；
2. bullets：恰好 3 条（信息不足可 2 条），每条一句话，按重要性排序，必须包含原文中的关键数字/日期/人名/产品名；
3. 只能基于给定摘要，不得编造事实、数字或链接；不要输出“据悉/或”等空话；
4. 同一事件只写一条；
5. 若摘要没有任何可报道的实质事实（仅标题、广告、活动预告或“点击查看原文”类引流语），
   输出 {{"id":0,"skip":true}}，严禁编造“用户可点击查看原文”之类的空话凑数；
6. 日期与年份必须严格来自原文：原文写“明年/去年/近日”等相对时间时，按发布日期换算为具体年月
   （发布于2026年12月的“明年一季度”=2027年一季度），无法确定就保留“明年”等原说法，严禁臆造年份。

候选（编号|发布日期|媒体|标题|摘要；发布日期为北京时间）：
{items}

只输出 JSON：
{{"items":[{{"id":0,"title":"...","bullets":["...","...","..."]}}]}}"""

WEEKLY_PROMPT = """你是《AI 行业周动态》主编，关注 AI 行业高影响力动态，优先：手机/AI 硬件、具身智能/机器人、世界模型，其次为大模型突破、芯片算力、头部公司商业、监管与重磅观点；同时保留短视频/短剧/网文等内容产业的重磅动态。

本期时间窗为 {window}（北京时间，含首尾两天），下面是该窗口内已筛选的资讯（编号|分类|媒体|标题|摘要）：
{items}

任务：
1. 把同一事件/同一发布的多条报道合并为一个条目（用 ids 列出所有相关编号），不同事件不要合并；
2. 选出本周最有影响力的 12-20 个条目，宁缺毋滥；
3. title：20-40 字中文，陈述事件并带关键数字；
4. bullets：3-4 条中文要点，每条一句、信息密度高、数字准确、按重要性排序，可综合多源信息；
   年份/日期必须沿用候选要点中的表述，严禁改动或自行推算年份；
5. category 取：{cats}；
6. 按影响力从高到低排序；
7. ids 必须来自给定编号，严禁编造编号；不要输出链接（链接由程序回填）。

只输出 JSON：
{{"items":[{{"ids":[1,7],"category":"AI行业动态","title":"...","bullets":["...","..."]}}]}}"""

FINAL_PROMPT = """你是《AI 行业周动态》总编。下面是跨批聚合后的 {n} 条候选条目（序号|分类|标题|要点）。
请做终审：
1. 只合并同一事件/同一发布的多条候选（不同媒体报道同一件事），把它们的序号放进同一个 ids；
   主题相近但彼此独立的事件（如不同公司的发布、不同报告、不同产品）严禁合并，宁可条目多一些；
2. 选出影响力最高的 12-18 条，宁缺毋滥；优先手机/AI 硬件、具身智能/机器人、世界模型，
   其次大模型突破、芯片算力、头部公司商业、监管政策与重磅观点，兼顾内容产业重磅动态；
3. 按影响力从高到低排序；
4. title：20-40 字中文，陈述事件并带关键数字；bullets：3-4 条中文要点，信息密度高、数字准确，
   综合各候选的事实，不要保留重复表述；年份/日期必须沿用候选原文，严禁自行推算或改动；
5. category 只能取：{cats}；ids 必须是下面存在的候选序号，严禁编造；不要输出链接。

只输出 JSON：
{{"items":[{{"ids":[0,3],"category":"AI行业动态","title":"...","bullets":["...","..."]}}]}}

候选：
{compact}"""


def _merge_usage(total, usage):
    for k, v in (usage or {}).items():
        if isinstance(v, (int, float)):
            total[k] = total.get(k, 0) + v


CACHE_DIR = OUT / "cache"
PROMPT_VERSION = "v5"        # filter / analyze 阶段提示词版本
WEEKLY_VERSION = "v7"        # weekly 聚合/终审提示词版本（独立，避免改周报使其他缓存失效）


def _cache_key(stage, model, items):
    ver = WEEKLY_VERSION if stage == "weekly" else PROMPT_VERSION
    urls = "|".join(sorted(it["url"] for it in items))
    h = __import__("hashlib").sha1(f"{ver}|{stage}|{model}|{urls}".encode()).hexdigest()[:16]
    return CACHE_DIR / f"{stage}-{h}.json"


def cache_load(path):
    try:
        return json.loads(path.read_text())
    except Exception:
        return None


def cache_save(path, obj):
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def batch(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def _filter_call(key, model, grp, bi, total_usage, tag="filter"):
    lines = []
    for it in grp:
        summary = re.sub(r"\s+", " ", it["summary"])[:350]
        lines.append(f'{it["_idx"]}|{it["source"]}|{it["title"]}|{summary}')
    prompt = FILTER_PROMPT.format(cats="、".join(CATEGORIES), items="\n".join(lines))
    data, usage = llm_json(key, model, prompt, 6000, f"{tag}-{bi}")
    _merge_usage(total_usage, usage)
    out = {}
    for r in data.get("results", []):
        try:
            out[int(r["id"])] = {
                "keep": bool(r.get("keep")),
                "category": r.get("category") if r.get("category") in CATEGORIES else "AI行业动态",
                "why": str(r.get("why", ""))[:120],
            }
        except Exception:
            continue
    return out


def filter_items(key, model, items, batch_size=30, use_cache=True):
    results = {}
    total_usage = {}
    cpath = _cache_key("filter", model, items) if use_cache else None
    cached = cache_load(cpath) if cpath else None
    if cached:
        url2idx = {it["url"]: it["_idx"] for it in items}
        for url, r in cached.get("results", {}).items():
            if url in url2idx:
                results[url2idx[url]] = r
        print(f"  初筛命中缓存 {len(results)} 条")

    pending = [it for it in items if it["_idx"] not in results]
    for bi, grp in enumerate(batch(pending, batch_size), 1):
        results.update(_filter_call(key, model, grp, bi, total_usage))
        print(f"  初筛批次 {bi}: {len(grp)} 条完成")

    # 模型漏返编号：缩小批次补跑最多 2 轮
    for rnd in range(2):
        missing_items = [it for it in pending if it["_idx"] not in results]
        if not missing_items:
            break
        print(f"  初筛补跑第 {rnd + 1} 轮: {len(missing_items)} 条")
        for bi, grp in enumerate(batch(missing_items, 8), 1):
            results.update(_filter_call(key, model, grp, f"retry{rnd+1}-{bi}", total_usage))

    if cpath:
        cache_save(cpath, {"results": {
            it["url"]: results[it["_idx"]] for it in items if it["_idx"] in results}})

    kept, dropped, missing = [], [], []
    for it in items:
        r = results.get(it["_idx"])
        if r is None:
            missing.append(it["_idx"])
            continue
        if r["keep"]:
            it["category"] = r["category"]
            it["filter_reason"] = r["why"]
            kept.append(it)
        else:
            dropped.append(it["_idx"])
    if missing:
        raise RuntimeError(f"初筛结果缺失编号: {missing[:10]}（补跑后仍失败，拒绝静默降级）")
    return kept, dropped, total_usage


def _cst_date(it):
    raw = it.get("published_utc") or ""
    try:
        return dt.datetime.fromisoformat(raw).astimezone(CST).strftime("%Y-%m-%d")
    except Exception:
        return "未知"


def _analyze_call(key, model, grp, bi, total_usage, tag="analyze"):
    by_id = {it["_idx"]: it for it in grp}
    lines = []
    for it in grp:
        summary = re.sub(r"\s+", " ", it["summary"])[:500]
        lines.append(f'{it["_idx"]}|{_cst_date(it)}|{it["source"]}|{it["title"]}|{summary}')
    prompt = ANALYZE_PROMPT.format(items="\n".join(lines))
    data, usage = llm_json(key, model, prompt, 12000, f"{tag}-{bi}")
    _merge_usage(total_usage, usage)
    out = {}
    for a in data.get("items", []):
        try:
            idx = int(a["id"])
            if idx not in by_id:
                continue
            if a.get("skip"):
                out[idx] = {"skip": True}
            else:
                out[idx] = {
                    "title": str(a.get("title", "")).strip(),
                    "bullets": [str(x).strip() for x in a.get("bullets", []) if str(x).strip()][:4],
                }
        except Exception:
            continue
    return out


def analyze_items(key, model, items, batch_size=12, use_cache=True):
    out = {}
    total_usage = {}
    cpath = _cache_key("analyze", model, items) if use_cache else None
    cached = cache_load(cpath) if cpath else None
    if cached:
        url2idx = {it["url"]: it["_idx"] for it in items}
        for url, a in cached.get("items", {}).items():
            if url in url2idx:
                out[url2idx[url]] = a
        print(f"  改写命中缓存 {len(out)} 条")

    pending = [it for it in items if it["_idx"] not in out]
    for bi, grp in enumerate(batch(pending, batch_size), 1):
        out.update(_analyze_call(key, model, grp, bi, total_usage))
        print(f"  改写批次 {bi}: {len(grp)} 条完成")

    for rnd in range(2):
        missing_items = [it for it in pending if it["_idx"] not in out]
        if not missing_items:
            break
        print(f"  改写补跑第 {rnd + 1} 轮: {len(missing_items)} 条")
        for bi, grp in enumerate(batch(missing_items, 4), 1):
            out.update(_analyze_call(key, model, grp, f"retry{rnd+1}-{bi}", total_usage))

    if cpath:
        cache_save(cpath, {"items": {
            it["url"]: out[it["_idx"]] for it in items if it["_idx"] in out}})

    missing = [it["_idx"] for it in items if it["_idx"] not in out]
    if missing:
        raise RuntimeError(f"改写结果缺失编号: {missing[:10]}（补跑后仍失败）")

    result = []
    skipped = 0
    for it in items:
        a = out[it["_idx"]]
        if a.get("skip") or not a.get("bullets"):
            skipped += 1
            continue
        it["analysis"] = a
        result.append(it)
    if skipped:
        print(f"  改写阶段丢弃无实质事实条目: {skipped} 条")
    return result, total_usage


def weekly_synthesize(key, model, items, window_label="本周", batch_size=60, use_cache=True):
    """items 已按周报时间窗过滤且含 analysis；跨批聚合，先分批聚类再总并。"""
    cpath = _cache_key("weekly", model, items) if use_cache else None
    cached = cache_load(cpath) if cpath else None
    if cached:
        print(f"  周聚合命中缓存：{len(cached.get('groups', []))} 条")
        return cached.get("groups", []), cached.get("usage", {})
    records = []
    for it in items:
        a = it["analysis"]
        records.append(
            f'{it["_idx"]}|{it["category"]}|{it["source"]}|{a["title"]}|'
            + " / ".join(a["bullets"])[:400])
    groups = []
    total_usage = {}
    for bi, grp in enumerate(batch(records, batch_size), 1):
        prompt = WEEKLY_PROMPT.format(
            cats="、".join(CATEGORIES), window=window_label, items="\n".join(grp))
        data, usage = llm_json(key, model, prompt, 16000, f"weekly-batch-{bi}")
        groups.extend(data.get("items", []))
        _merge_usage(total_usage, usage)
        print(f"  周聚合批次 {bi}: {len(grp)} 条完成，产出 {len(data.get('items', []))} 条")

    by_id = {it["_idx"]: it for it in items}
    final = []
    seen_keys = set()
    for g in groups:
        ids = []
        for x in g.get("ids", []):
            try:
                ids.append(int(x))
            except Exception:
                pass
        ids = [i for i in ids if i in by_id]
        if not ids:
            continue
        title = str(g.get("title", "")).strip()
        dedup_key = _norm_title(title)[:40]
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)
        sources = []
        for i in ids:
            src = by_id[i]
            sources.append({"name": src["source"], "url": src["url"],
                            "article_title": src["analysis"]["title"] or src["title"]})
        final.append({
            "category": g.get("category") if g.get("category") in CATEGORIES else "AI行业动态",
            "title": title,
            "bullets": [str(x).strip() for x in g.get("bullets", []) if str(x).strip()][:4],
            "ids": ids,
            "sources": sources,
        })
    # 总编终审：跨批合并同一事件（分批聚类看不到跨批重复）+ 精选 + 排序
    if len(final) > 12:
        compact = "\n".join(
            f'{n}|{g["category"]}|{g["title"]}|{" / ".join(g["bullets"])[:300]}'
            for n, g in enumerate(final))
        data, usage = llm_json(key, model, FINAL_PROMPT.format(
            cats="、".join(CATEGORIES), n=len(final), compact=compact), 8000, "weekly-final")
        picked = []
        for e in data.get("items", []):
            cand_ids = []
            for x in e.get("ids", []):
                try:
                    ci = int(x)
                except (TypeError, ValueError):
                    continue
                if 0 <= ci < len(final) and ci not in cand_ids:
                    cand_ids.append(ci)
            if not cand_ids:
                continue
            cat = e.get("category") if e.get("category") in CATEGORIES else "AI行业动态"
            srcs, seen_urls = [], set()
            for ci in cand_ids:
                for s in final[ci]["sources"]:
                    if s["url"] not in seen_urls:
                        seen_urls.add(s["url"])
                        srcs.append(s)
            title = str(e.get("title", "")).strip() or final[cand_ids[0]]["title"]
            bullets = [str(b).strip() for b in e.get("bullets", []) if str(b).strip()][:4]
            if not bullets:
                for ci in cand_ids:
                    for b in final[ci]["bullets"]:
                        if b not in bullets:
                            bullets.append(b)
                        if len(bullets) >= 4:
                            break
            picked.append({
                "category": cat,
                "title": title,
                "bullets": bullets[:4],
                "ids": cand_ids,
                "sources": srcs,
            })
        # 模型有效映射过少时不采用，避免异常输出清空周报
        if len(picked) >= 8:
            final = picked[:20]
        else:
            print(f"  [周终审] 有效条目仅 {len(picked)} 条，保留分批结果")
        _merge_usage(total_usage, usage)
    if cpath:
        cache_save(cpath, {"groups": final, "usage": total_usage})
    return final, total_usage


# ---------------------------------------------------------------- Render

def _src_labels(sources):
    """链接文字用文章标题（截断约 30 字），方括号转义；返回 (label, url) 列表。"""
    out = []
    for s in sources[:4]:
        label = s["article_title"] or s["name"]
        label = re.sub(r"\s+", " ", label)
        if len(label) > 30:
            label = label[:30] + "…"
        label = label.replace("[", "【").replace("]", "】")
        out.append((label, s["url"]))
    return out


def _src_links_weekly(sources):
    """AI行业周动态 Markdown 格式：多源用 | 分隔。"""
    return " | ".join(f"[{label}]({url})" for label, url in _src_labels(sources))


def render_weekly_xml(week_no, start, end, groups):
    """飞书 docs +update block_insert_after 可用的 XML 片段（仅 h2+条目，不含文档级 callout）。"""
    e = html.escape
    parts = [f"<h2>第{week_no}周｜{start:%m/%d}- {end:%m/%d}</h2>"]
    for g in groups:
        parts.append(f"<p><b>{e(g['title'], quote=True)}</b></p>")
        lis = "".join(f"<li>{e(b, quote=True)}</li>" for b in g["bullets"])
        parts.append(f"<ul>{lis}</ul>")
        links = " | ".join(
            f'<a href="{e(url, quote=True)}">{e(label, quote=True)}</a>'
            for label, url in _src_labels(g["sources"]))
        parts.append(f"<p>来源: {links}</p>")
        parts.append("<p></p>")
    return "".join(parts)


def render_weekly(week_no, start, end, groups, generated_at):
    related_path = ROOT / "related-links.local.md"
    related = related_path.read_text(encoding="utf-8").strip() if related_path.is_file() else ""
    lines = [
        "# AI行业周动态",
        "",
        "> 关注AI行业高影响力动态，prefer手机/硬件/具身智能/世界模型",
        *([">", "> 关联文档：" + related] if related else []),
        "",
        f"## 第{week_no}周｜{start:%m/%d}- {end:%m/%d}",
        "",
        f"<!-- 由 ai_news.py 于 {generated_at:%Y-%m-%d %H:%M} CST 自动抓取生成；共 {len(groups)} 条 -->",
        "",
    ]
    for g in groups:
        lines.append(f"**{g['title']}**")
        lines.append("")
        for b in g["bullets"]:
            lines.append(f"- {b}")
        lines.append("")
        lines.append(f"来源: {_src_links_weekly(g['sources'])}")
        lines.append("")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def render_daily(date_str, items, generated_at):
    by_cat = {c: [] for c in CATEGORIES}
    for it in items:
        by_cat.setdefault(it.get("category", "AI行业动态"), []).append(it)
    lines = [f"## {date_str}", ""]
    for cat in CATEGORIES:
        arr = by_cat.get(cat) or []
        if not arr:
            continue
        lines.append(f"### {cat}")
        lines.append("")
        for it in arr:
            a = it["analysis"]
            lines.append(f"**{a['title']}**")
            lines.append("")
            for b in a["bullets"]:
                lines.append(f"- {b}")
            lines.append("")
            lines.append(f"来源：[{it['source']}]({it['url']})")
            lines.append("")
    lines.append(f"<!-- 生成于 {generated_at:%Y-%m-%d %H:%M} CST，共 {len(items)} 条 -->")
    return "\n".join(lines).rstrip() + "\n"


# ---------------------------------------------------------------- week number

WEEK_EPOCH = dt.date(2026, 1, 5)  # 飞书 wiki：2026-01-05 当周记为第 1 周

def week_no_of(monday):
    return (monday - WEEK_EPOCH).days // 7 + 1


def cst_now():
    return dt.datetime.now(CST)


def parse_cst_date(s):
    return dt.date.fromisoformat(s)


# ---------------------------------------------------------------- main

def load_sources(path):
    cfg = json.loads(Path(path).read_text())
    return cfg.get("sources", []), cfg


def assign_idx(items):
    for i, it in enumerate(items):
        it["_idx"] = i
    return items


def save_json(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def cmd_fetch(args, sources, cutoff):
    print(f"[1/3] 抓取 {sum(1 for s in sources if s.get('enabled', True))} 个源 ...")
    items, errors, undated = fetch_all(sources, cutoff, args.max_items)
    ts = cst_now().strftime("%Y%m%d-%H%M%S")
    raw_path = OUT / f"raw-{ts}.json"
    save_json(raw_path, {
        "generated_at": cst_now().isoformat(),
        "cutoff_utc": cutoff.isoformat(),
        "count": len(items),
        "undated_dropped": undated,
        "errors": errors,
        "items": [{k: v for k, v in it.items() if k != "_idx"} for it in items],
    })
    print(f"  命中 {len(items)} 条（无日期丢弃 {undated}）-> {raw_path.relative_to(ROOT)}")
    for e in errors:
        print(f"  [源错误] {e}", file=sys.stderr)
    return items


def run_pipeline(args, sources, mode):
    now = cst_now()
    if args.week_start:
        start_date = parse_cst_date(args.week_start)
        end_date = start_date + dt.timedelta(days=6)
        if args.week_end:
            end_date = parse_cst_date(args.week_end)
        cutoff = dt.datetime.combine(start_date, dt.time.min, CST).astimezone(dt.timezone.utc)
    elif args.days:
        cutoff = (now - dt.timedelta(days=args.days)).astimezone(dt.timezone.utc)
        start_date = (now - dt.timedelta(days=args.days)).date()
        end_date = now.date()
    else:
        if mode == "weekly":
            # 默认：上一个完整周一~周日
            monday_this = now.date() - dt.timedelta(days=now.weekday())
            start_date = monday_this - dt.timedelta(days=7)
            end_date = start_date + dt.timedelta(days=6)
            cutoff = dt.datetime.combine(start_date, dt.time.min, CST).astimezone(dt.timezone.utc)
        else:
            cutoff = (now - dt.timedelta(hours=args.hours)).astimezone(dt.timezone.utc)
            start_date = now.date() - dt.timedelta(days=1)
            end_date = now.date()

    if args.raw_snapshot:
        items = json.loads(Path(args.raw_snapshot).read_text(encoding="utf-8"))["items"]
        print(f"[1/3] 复用原始抓取：{len(items)} 条")
    else:
        items = cmd_fetch(args, sources, cutoff)
    if mode == "weekly":
        items = [it for it in items if start_date.isoformat() <= _cst_date(it) <= end_date.isoformat()]
    if args.keywords:
        kw = json.loads(Path(args.keywords).read_text(encoding="utf-8"))
        pattern = re.compile("|".join(r"\bAI\b" if w == "AI" else re.escape(w)
                                      for w in kw["zh"] + kw["en"]), re.I)
        items = [it for it in items if pattern.search(it["title"] + " " + it["summary"])]
    if not items:
        print("时间窗内没有抓到任何条目，结束。", file=sys.stderr)
        return

    key = load_api_key(args.key_file)
    model = args.model or os.environ.get("ARK_MODEL") or DEFAULT_MODEL
    print(f"[2/3] 模型初筛（model={model}）...")
    assign_idx(items)
    kept, dropped, usage1 = filter_items(key, model, items, use_cache=not args.no_cache)
    print(f"  保留 {len(kept)} / {len(items)}，丢弃 {len(dropped)}")

    filtered_path = OUT / "filtered_news.json"
    save_json(filtered_path, {
        "generated_at": now.isoformat(),
        "model": model,
        "window_cutoff_utc": cutoff.isoformat(),
        "total": len(items),
        "kept": len(kept),
        "usage": usage1,
        "items": [{k: v for k, v in it.items() if k != "_idx"} for it in kept],
    })
    print(f"  -> {filtered_path.relative_to(ROOT)}")

    if args.filter_only:
        return

    if not kept:
        print("初筛后无保留条目。", file=sys.stderr)
        return

    print("[3/3] 深度改写 ...")
    kept, usage2 = analyze_items(key, model, kept, use_cache=not args.no_cache)
    if not kept:
        print("改写后无实质条目，跳过日报/周报生成。", file=sys.stderr)
        return

    date_str = now.strftime("%Y-%m-%d")
    daily_md = render_daily(date_str, kept, now)
    daily_path = OUT / f"daily-{date_str}.md"
    daily_path.write_text(daily_md, encoding="utf-8")
    print(f"  日报 -> {daily_path.relative_to(ROOT)}")

    # 归档（仿 archive_daily.py）
    archive_path = OUT / "archive" / f"{date_str}.json"
    save_json(archive_path, {
        "date": date_str,
        "generated_at": now.isoformat(),
        "model": model,
        "kept_count": len(kept),
        "items": [{k: v for k, v in it.items() if k != "_idx"} for it in kept],
        "usage": {"filter": usage1, "analyze": usage2},
    })
    print(f"  归档 -> {archive_path.relative_to(ROOT)}")

    if mode in ("weekly", "all"):
        # 严格按周报窗口（北京时间，含首尾）过滤；抓取只有起始下界，周末之后的新闻不得进入本期
        window_items = [
            it for it in kept
            if start_date.isoformat() <= _cst_date(it) <= end_date.isoformat()
        ]
        print(f"[周选] 窗口 {start_date} ~ {end_date}（北京时间）内 {len(window_items)} 条"
              f" / 改写后共 {len(kept)} 条")
        if not window_items:
            print("窗口内没有可用条目，跳过周报生成。", file=sys.stderr)
            return
        print("[周选] 同事件聚合与周选 ...")
        window_label = f"{start_date:%Y-%m-%d} 至 {end_date:%Y-%m-%d}"
        groups, usage3 = weekly_synthesize(
            key, model, window_items, window_label=window_label,
            use_cache=not args.no_cache)
        # 用窗口起点所在周一作为周编号锚点（编号口径与飞书 wiki 一致：2026-01-05 为第 1 周）
        week_monday = start_date - dt.timedelta(days=start_date.weekday())
        wno = week_no_of(week_monday)
        end_label = week_monday + dt.timedelta(days=6)
        weekly_md = render_weekly(wno, week_monday, end_label, groups, now)
        weekly_xml = render_weekly_xml(wno, week_monday, end_label, groups)
        base = OUT / "weekly" / f"第{wno}周-{week_monday:%m%d}-{end_label:%m%d}"
        base.with_suffix(".md").write_text(weekly_md, encoding="utf-8")
        base.with_suffix(".xml").write_text(weekly_xml, encoding="utf-8")
        save_json(base.with_suffix(".json"), {
            "week_no": wno,
            "week_start": week_monday.isoformat(),
            "week_end": end_label.isoformat(),
            "window_start": start_date.isoformat(),
            "window_end": end_date.isoformat(),
            "generated_at": now.isoformat(),
            "model": model,
            "source_item_count": len(window_items),
            "kept_total": len(kept),
            "groups": groups,
            "usage": {"filter": usage1, "analyze": usage2, "weekly": usage3},
        })
        print(f"  周报 -> {base.with_suffix('.md').relative_to(ROOT)}（{len(groups)} 条）")


def main():
    p = argparse.ArgumentParser(description="AI 动态抓取复刻流水线")
    p.add_argument("mode", nargs="?", default="weekly",
                   choices=["fetch", "filter", "daily", "weekly", "all"],
                   help="fetch=只抓取；filter=抓到初筛；daily=日报；weekly=周报（默认）；all=日报+周报")
    p.add_argument("--sources", default=str(ROOT / "sources.json"))
    p.add_argument("--model", default=None)
    p.add_argument("--raw-snapshot", help="从已有 raw JSON 重跑初筛及后续阶段")
    p.add_argument("--keywords", help="用 JSON 中的中英文词表预筛标题及摘要")
    p.add_argument("--key-file", default=None)
    p.add_argument("--hours", type=int, default=24, help="daily 模式回溯小时数")
    p.add_argument("--days", type=int, default=0, help="滚动回溯天数（>0 时优先于默认周窗口）")
    p.add_argument("--week-start", default=None, help="周报窗口起点 YYYY-MM-DD（周一）")
    p.add_argument("--week-end", default=None)
    p.add_argument("--max-items", type=int, default=0)
    p.add_argument("--filter-only", action="store_true")
    p.add_argument("--no-cache", action="store_true", help="不使用阶段缓存")
    args = p.parse_args()

    OUT.mkdir(exist_ok=True)
    (OUT / "archive").mkdir(exist_ok=True)
    (OUT / "weekly").mkdir(exist_ok=True)

    sources, cfg = load_sources(args.sources)
    # filter 模式只跑初筛
    if args.mode == "fetch":
        now = cst_now()
        cutoff = (now - dt.timedelta(hours=args.hours)).astimezone(dt.timezone.utc)
        if args.days:
            cutoff = (now - dt.timedelta(days=args.days)).astimezone(dt.timezone.utc)
        cmd_fetch(args, sources, cutoff)
        return
    if args.mode == "filter":
        args.filter_only = True
        run_pipeline(args, sources, "daily")
        return
    run_pipeline(args, sources, args.mode)


if __name__ == "__main__":
    main()
