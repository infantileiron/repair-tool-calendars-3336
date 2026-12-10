# 环芦器务·气动工具授权送修

环芦器务的 8 人售后组接到轻型气动工具漏气或间歇类报修。转单员原本按品牌查授权商，往往漏掉有适合故障族资质的跨品牌站点，也会把已满台架的站点交给送修员。

交接结果为附故障族授权与确认可接件工作日的售后送修交接票。

## 本地运行

使用 Python 3.11.2。应用只依赖标准库，SQLite 以 WAL 模式保存状态。
在新数据文件上运行演示。命令接受 JSON 文件，也可使用 `-` 从标准输入读取。

```sh
export CATALOG_DB=data/example.sqlite3
python3 -m app seed
python3 -m app demo
python3 -m app --actor demo-viewer --role viewer search examples/query.json
python3 -m app --actor demo-viewer --role viewer search examples/dirty-query.json
python3 -m app operate examples/operation.json --key sample-operation
python3 -m app --actor demo-viewer --role viewer search examples/after-query.json
python3 -m app deltas --limit 4
python3 -m unittest
```

正常样例首条结果为 `SV-21`。异常样例命令报告结构化输入错误。
可在已配置 pytest 的测试环境中运行 `pytest -q`。

## 业务流程

- 08:00 录入维修伙伴当日台架可接分钟。
- 08:30 用 hiss at inlet 查询 Fawn 品牌轻型工具。
- 08:40 比对品牌授权、故障族授权和替代词。
- 09:00 按当前查询候选派出 GA-405。
- 09:20 收到东渠站台架收紧，更新经确认的维修分钟。
- 09:30 验证派修候选和等待原因。

## 夜班报修词表签验（96 张留样）

夜班班长签今晚用词表前，用固定 96 张留样复核：24 张 `air leak`+`intermittent` 双故障（签字期望回访澄清）、
48 张 `unlisted sound` 生词（词务员辨词）、24 张 `puff`（师傅确认进气口漏气，直派东渠 `SV-21`）。
旧验单只比首个派站 id、把所有无站结果压成 `None`（旧存根只记「没派站」），会把误送辨词队列的
24 张双故障单也算通过，得到虚假的 96/96。`app.signoff` 改为比对**完整处置动作与去向**，并复用真实
词项推理与授权路由：

```sh
python3 -m app --db data/night.sqlite3 signoff verify --vocab new \
  --out reports/night-signoff-report.json --markdown reports/night-signoff-report.md
python3 -m app --db data/night.sqlite3 signoff concurrency --workers 8 --limit 0.15
python3 -m app --db data/night.sqlite3 --actor night-shift-lead --role publisher \
  signoff sign --key night-vocab-sign-20261210 --report reports/night-signoff-report.json \
  --receipt-out reports/night-signoff-receipt.json
# 回执丢失后用同一 --key 重试，读回同一回执，同一张签单只生效一次。
```

修正后的口径（`tests/test_signoff.py` 锁定）：新词表实际判对 **72/96**（48 生词交词务员 +
24 puff 直派东渠），24 张双故障全被误送辨词队列；puff 直派东渠 **24/24**。一名熟手交班前可从
错分单挽回 12 张（`LY-DU-01..12` 走回访），余 **12 张**（`LY-DU-13..24`）移交早班；报告建议
**有条件启用新词表**。验单绑定核验时的现行词表校验和，签字时若另一班长已换表，`sign` 返回 409
（旧验单不能签发，线上保留刚换版本）；8 路并发核验每人等待上限 0.15 秒。HTTP 对应
`POST /v1/signoff/verify`、`POST /v1/signoff/concurrency`、`POST /v1/signoff/sign`。

## HTTP 服务

通过环境变量传入三枚不同、长度至少 24 位的 ASCII 令牌。
`viewer` 可查询和反馈，`editor` 可导入和预演，`publisher` 可发布、回滚和审计。
`CATALOG_DB` 指定本地 SQLite 文件。`CATALOG_PORT` 可覆盖 Compose 的宿主机端口。

```sh
export CATALOG_VIEWER_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
export CATALOG_EDITOR_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
export CATALOG_PUBLISHER_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
docker compose up --build -d
```

默认 Compose 端口为 19848，健康检查为 `/healthz`。本地可运行 `python3 -m app serve --seed`。
可用接口见 [HTTP 字段](docs/http.md)，上线与回滚规则见 [变更发布](docs/releases.md)。

## 目录结构

```text
app/                  Python 应用入口、命令和 HTTP 服务
  access.py           三角色授权与请求身份
  cli*.py             JSON 子命令、输入解析和错误退出
  http_api.py         ThreadingHTTPServer 与请求并发上限
  protocol.py         版本化 HTTP 路由及 JSON 请求边界
  db.py / schema.py   SQLite WAL 初始化、事务和表约束
  inventory.py        有序输入、软撤回与草稿快照
  postings.py         版本化倒排词项及增量更新
  releases.py         发布代次、校验与回滚
  release_checks.py   样例预演及校验签名
  search.py           请求读取固定代次并分发给领域引擎
  mutations.py        在同一事务内执行领域操作和重新发布
  feedback.py        曝光与反馈登记
  journal.py         幂等回执和审计事件
  domain/            本业务查询、写入规则与演示数据
    contracts.py    项目约定、演示数据和可用操作
    engine.py       在线检索、推荐或答案选择
    workflow.py     业务变更校验及生成记录变更
    routing.py       查询和写入共用的业务规则
tests/               unittest 业务规则、并发、发布与端到端测试
examples/            正常查询、异常查询和上线操作 JSON
docs/                HTTP 合约和发布运行说明
Dockerfile           固定到 Python 3.11.2 的基础镜像
compose.yaml         API 服务和 SQLite 命名卷
requirements.txt     空依赖清单
pyproject.toml       工程元数据和可选 pytest 发现配置
```
