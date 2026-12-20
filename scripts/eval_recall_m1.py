"""M1 Reproducibility & Paraphrased Semantic Recall Benchmark (30-M1-RETRIEVAL.md §5).

Measures separately:
  1. Pointer recall (100% target)
  2. Paraphrased semantic recall via full 4-channel recall() (>95% target)
  3. ANN-only (sqlite-vec + BAAI/bge-small-zh-v1.5) vs Tag-only ablation
  4. Single-query embed() latency p50 / p95 / p99 (< 200ms M3 probe budget)

Usage:
    python scripts/eval_recall_m1.py --paraphrase
    python scripts/eval_recall_m1.py --db data/e1_adversarial.db
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.embeddings import DEFAULT_EMBED_MODEL, get_default_embedder
from memservice.ingest import SQLiteIngestor
from memservice.jobs import enqueue_missing_embed_jobs, run_embed_jobs
from memservice.retrieval import (
    Budget,
    SQLiteRetriever,
    Scope,
    evaluate_compaction_reproducibility,
)
from memservice.schema import init_db

# 30 realistic engineering memories paired with paraphrased queries (deliberately avoiding literal prefixes)
PARAPHRASE_CASES: list[tuple[str, str]] = [
    (
        "八月我们动过账单导出链路，当时卡在时区偏移，你决定先临时绕过，没说要不要回补",
        "之前报表下载时间差那个坑，跳过之后到底补不补",
    ),
    (
        "支付回调幂等锁超时导致重复扣款，排查发现 Redis 锁续期协程被长 GC 阻塞",
        "结账通知重入多扣钱了，好像是分布式锁过期续不上",
    ),
    (
        "报表分页游标序列化格式和防篡改签名方案还没定，M1 阶段先只支持单页返回",
        "翻页 token 怎么编码防伪造还没敲定，目前只能看第一页",
    ),
    (
        "离线物理清除运维脚本的审批人流程还没拍板，暂时只通过环境变量令牌兜底",
        "彻底删历史数据到底由谁批准还没定下来",
    ),
    (
        "SQLite 开启 WAL 模式后并发写入锁等待明显下降，但要记得定期 checkpoint 防止 wal 膨胀",
        "本地嵌入式库写冲突变少了，不过日志文件会变大得定期刷盘",
    ),
    (
        "音频流解码缓冲区溢出边界修复：帧长字段做无符号上界校验后再分配内存",
        "声音流解析越界崩溃那个 bug，后来加了包长度上限检查",
    ),
    (
        "容器镜像改用多阶段构建，把编译器留在 builder 层，线上产物从 1.2GB 缩减到 85MB",
        "Docker 打包瘦身之后体积从一吉多降到几十兆",
    ),
    (
        "移动端长列表虚拟滚动快速下滑出现白屏，原因是回收窗口过小导致渲染跟不上",
        "手机页面猛划列表会闪空白，因为预渲染缓冲区太窄",
    ),
    (
        "二进制协议头校验和计算因大小端字节序不一致导致 ARM 与 x86 节点互验失败",
        "跨芯片架构网络包校验不通过，字节排列顺序搞反了",
    ),
    (
        "灰度发布流量染色通过网关透传自定义请求头实现，下游异步队列也要保留该标记",
        "金丝雀放量给请求打标，消息总线消费端别把标签弄丢",
    ),
    (
        "异步补抽取任务重试超限后不得静默丢弃，必须转入 dead 状态并写入告警事件",
        "后台抽取反复失败不能悄悄扔掉，要进死信并报警",
    ),
    (
        "用户登录态刷新令牌在多标签页并发请求时发生竞态，导致旧 token 提前失效被踢下线",
        "浏览器开好几个页签同时续期登录态会互相顶掉退出",
    ),
    (
        "全文检索中文分词采用 SQLite FTS5 trigram，两字以内短词退回 instr 子串扫描",
        "中文关键词搜索用三字切分索引，特别短的词兜底扫子串",
    ),
    (
        "对象存储大文件分片上传实现断点续传，每片按 SHA256 校验后再合并提交",
        "传大附件断网能接着传，每一块都算哈希核对完整性",
    ),
    (
        "配置中心热更新回调函数里反向获取全局读锁，触发了主线程与监听线程死锁",
        "动态改参数推送时回调拿锁顺序冲突，整个进程卡死了",
    ),
    (
        "定时巡检任务全部卡在整点触发把下游打挂，后来加了随机抖动偏移错峰执行",
        "所有周期脚本同时零分启动把后端压垮了，改成错开时间跑",
    ),
    (
        "日志脱敏正则表达式存在灾难性回溯，遇到超长 URL 时单条日志耗时飙升到 3 秒",
        "打码敏感信息那个正则遇到长链接会卡死几秒钟",
    ),
    (
        "跨机房数据库主从复制延迟突增，定位到大事务批量更新十万行未分批提交",
        "异地从库同步慢半拍，因为一口气改了太多行没拆小批次",
    ),
    (
        "TLS 证书自动轮换钩子收紧文件权限到 600，私钥禁止落入容器镜像层",
        "HTTPS 密钥自动续签脚本限制读写权限，别打进镜像里",
    ),
    (
        "消息队列消费组频繁重平衡导致重复消费，消费端必须按业务幂等键去重",
        "MQ 节点抖动反复重新分配分区，下游处理要防同一条跑两遍",
    ),
    (
        "热点缓存失效瞬间大量请求打穿到数据库，加了单飞互斥锁只放一个回源查询",
        "冷启动或者过期那一秒全涌进 DB，用互斥合并只查一次",
    ),
    (
        "新老存储引擎双写迁移期间每天跑抽样对账脚本，比对字段哈希确认零差异",
        "换底层存储同步写两份的时候，天天抽查两边内容是不是完全一致",
    ),
    (
        "客户端本地索引文件异常损坏时自动触发全量重建，并向审计日志记录恢复耗时",
        "本机检索库坏了能自己重新生成一遍，顺便把耗时记进审计",
    ),
    (
        "工单附件上传后先入隔离区做异步病毒扫描，扫描通过才切换为可下载状态",
        "用户传的文件先关进沙箱查毒，没问题再放开下载链接",
    ),
    (
        "对外接口限流采用令牌桶算法，突发容量设为平均 QPS 的两倍防瞬时毛刺误杀",
        "API 节流允许短时间冲高到均值两倍，免得正常峰值被误拦",
    ),
    (
        "夜间定时备份脚本改用硬链接增量快照，磁盘占用降了七成且恢复时间不变",
        "半夜归档数据换成增量快照省了大半硬盘空间",
    ),
    (
        "搜索结果排序必须保证全序 tie-break，严禁依赖浮点末位或数据库默认返回顺序",
        "打分一样的时候顺序不能乱飘，得有稳定的兜底排序键",
    ),
    (
        "自动注入上下文的提示文本只能读取规则净化后的投影字段，严禁拼接原始用户输入",
        "往提示词里自动塞记忆只准用洗白后的安全字段，防注入污染",
    ),
    (
        "前端打包产物的 sourcemap 只上传到内网监控平台，公网 CDN 严禁暴露源码映射",
        "线上 JS 排错映射表只发给内部报错系统，别放外网让人看到源码",
    ),
    (
        "核心节点废弃后只改状态机不物理删行，旧 ID 登记进墓碑表永久禁止再次分配",
        "淘汰掉的主题节点不能真删记录，编号进了黑名单以后永不复用",
    ),
]


def _percentile(vals: list[float], pct: float) -> float:
    if not vals:
        return 0.0
    ordered = sorted(vals)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return float(ordered[idx])


def run_paraphrase_benchmark() -> dict[str, Any]:
    """Run full paraphrased semantic recall evaluation using FastEmbedder + sqlite-vec."""
    db = init_db(":memory:")
    ingestor = SQLiteIngestor(db)
    embedder = get_default_embedder()
    retriever = SQLiteRetriever(db, embedder=embedder)
    now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    try:
        ev_map: list[tuple[str, str, str]] = []
        for idx, (doc, query) in enumerate(PARAPHRASE_CASES, start=1):
            ts = (now - timedelta(days=2)).isoformat()
            ev_id = ingestor.on_hook(
                {
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:m1-bench",
                    "turn": idx,
                    "ts": ts,
                    "role": "user",
                    "kind": "prompt",
                    "workspace": "/repo/bench",
                    "raw": doc,
                    "meta": {"agent_type": "main"},
                }
            )
            ev_map.append((ev_id, doc, query))

        # Emit compaction boundary
        ingestor.on_hook(
            {
                "hook_name": "PreCompact",
                "harness": "cc",
                "session_id": "cc:m1-bench",
                "turn": 99,
                "ts": now.isoformat(),
                "role": "system",
                "kind": "compaction",
                "workspace": "/repo/bench",
                "raw": "compaction boundary",
                "meta": {"agent_type": "main"},
            }
        )

        # Process async embed jobs (query path is strictly read-only!)
        t_idx = time.perf_counter()
        while run_embed_jobs(db, embedder=embedder, limit=50)["claimed"] > 0:
            pass
        index_ms = (time.perf_counter() - t_idx) * 1000.0

        pointer_ok = 0
        full_top1 = 0
        full_top3 = 0
        full_top10 = 0
        ann_top10 = 0
        tag_top10 = 0
        embed_latencies_ms: list[float] = []
        missed_full: list[dict[str, str]] = []
        missed_ann: list[dict[str, str]] = []

        for ev_id, doc, query in ev_map:
            # 1) Pointer fetch
            row = db.execute("SELECT raw FROM visible_event WHERE event_id = ?", (ev_id,)).fetchone()
            if row is not None and row["raw"] == doc:
                pointer_ok += 1

            # 2) Measure single-query embed latency (M3 probe 200ms budget check)
            t0 = time.perf_counter()
            q_vec = embedder.embed_query(query)
            embed_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

            # 3) ANN-only (sqlite-vec) top-10
            ann_cands = retriever.ann_search(q_vec, topk=10)
            ann_ids = [c.id for c in ann_cands[:10]]
            if ev_id in ann_ids:
                ann_top10 += 1
            else:
                missed_ann.append({"ev_id": ev_id, "query": query, "doc": doc[:50]})

            # 4) Tag-only (FTS5) top-10 ablation
            tag_cands = retriever.tag_inverted(query, topk=10)
            if ev_id in [c.id for c in tag_cands[:10]]:
                tag_top10 += 1

            # 5) Full 4-channel recall()
            res = retriever.recall(
                query,
                Scope(workspace="/repo/bench"),
                Budget(core_tokens=4000, sat_tokens=4000, max_items=10),
                now=now,
            )
            ranked_ev_ids = [h["ev_ids"][0] for h in res["hits"] if h["ev_ids"]]
            if ev_id in ranked_ev_ids[:1]:
                full_top1 += 1
            if ev_id in ranked_ev_ids[:3]:
                full_top3 += 1
            if ev_id in ranked_ev_ids[:10]:
                full_top10 += 1
            else:
                missed_full.append({"ev_id": ev_id, "query": query, "doc": doc[:50]})

        total = len(ev_map)
        ptr_rate = pointer_ok / total
        full_rate = full_top10 / total
        ann_rate = ann_top10 / total
        tag_rate = tag_top10 / total
        emb_p50 = _percentile(embed_latencies_ms, 50.0)
        emb_p95 = _percentile(embed_latencies_ms, 95.0)
        emb_p99 = _percentile(embed_latencies_ms, 99.0)

        return {
            "mode": "paraphrase_semantic_benchmark",
            "embed_model": DEFAULT_EMBED_MODEL,
            "embed_dim": embedder.dim,
            "vector_backend": "sqlite-vec (vec0 cosine)",
            "total_cases": total,
            "batch_index_ms": round(index_ms, 1),
            "pointer_recall_rate": ptr_rate,
            "full_recall_top1_rate": round(full_top1 / total, 4),
            "full_recall_top3_rate": round(full_top3 / total, 4),
            "full_recall_top10_rate": round(full_rate, 4),
            "ann_only_top10_rate": round(ann_rate, 4),
            "tag_only_top10_rate": round(tag_rate, 4),
            "embed_latency_p50_ms": round(emb_p50, 1),
            "embed_latency_p95_ms": round(emb_p95, 1),
            "embed_latency_p99_ms": round(emb_p99, 1),
            "missed_full": missed_full,
            "missed_ann": missed_ann,
            "passed": ptr_rate == 1.0 and full_rate > 0.95 and ann_rate > 0.95 and emb_p99 < 200.0,
        }
    finally:
        db.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Evaluate M1 compaction & semantic recall (30 §5)")
    parser.add_argument("--db", help="SQLite DB path for compaction reproducibility eval")
    parser.add_argument(
        "--paraphrase",
        action="store_true",
        help="Run the 30-case paraphrased semantic recall benchmark (sqlite-vec + bge-small-zh-v1.5)",
    )
    args = parser.parse_args()

    if args.paraphrase or not args.db:
        result = run_paraphrase_benchmark()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["passed"] else 1

    conn = init_db(args.db)
    try:
        fts_count = conn.execute("SELECT count(*) FROM event_fts").fetchone()[0]
        ev_count = conn.execute("SELECT count(*) FROM event_log").fetchone()[0]
        if fts_count == 0 and ev_count > 0:
            conn.execute("INSERT INTO event_fts(event_id, raw) SELECT event_id, raw FROM event_log")
            conn.commit()
        # Rebuild event_vec asynchronously via embed_job worker
        conn.execute("DELETE FROM event_vec")
        conn.execute("DELETE FROM extraction_job WHERE stage = 'embed'")
        conn.commit()
        enqueue_missing_embed_jobs(conn)
        embedder = get_default_embedder()
        while run_embed_jobs(conn, embedder=embedder, limit=50)["claimed"] > 0:
            pass
        retriever = SQLiteRetriever(conn, embedder=embedder)
        result = evaluate_compaction_reproducibility(conn, retriever)
    finally:
        conn.close()

    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
