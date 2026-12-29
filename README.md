# AI 动态抓取

从 `sources.json` 中启用的 RSS / Atom 来源抓取报道，去重，用 DeepSeek V4.1 Flash 12.14（`deepseek-v4-1-flash-1214-261214`）筛选并整理为带原文链接的中文周报。默认统计北京时间上一完整周一至周日，按报道发布时间归档。

## 在 GitHub 上运行

在仓库 Settings → Secrets and variables → Actions 新增仓库 Secret `ARK_API_KEY`，使用有权调用上述模型的火山方舟凭证。然后在 Actions → AI 行业周报 → Run workflow 手动运行；完成后下载 `ai-news-weekly`，包含 Markdown、JSON 与飞书 XML 片段。模型调用使用该凭证的方舟配额。

GitHub 工作流只提供手动触发，不重复执行已有的周一 09:00 本地自动化。它生成报告文件，不做飞书写入。私有的飞书文档配置、历史抓取快照和报告均不在仓库中。

## 在本地运行

需要 Python 3.10+、curl。无需安装第三方 Python 包。通过环境变量配置凭证，或使用 `--key-file` 指定自管文件。

```bash
python3 ai_news.py weekly --keywords backfill_keywords.json
python3 ai_news.py fetch --days 7
python3 ai_news.py --help
```

周报位于 `outputs/weekly/`。标题或摘要命中词表中任一关键词即可进入候选；英文忽略大小写，AI 按整词匹配。不给 `--keywords` 则直接让模型初筛。滚动 RSS 可能只覆盖最近几日；历史重跑可指定 `--raw-snapshot`、`--week-start` 和 `--week-end`，已过期的报道需要另行取得历史快照。
