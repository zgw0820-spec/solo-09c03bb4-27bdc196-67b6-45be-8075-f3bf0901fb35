# pprof 多实例性能差分工作台

排查多实例性能退化时，畸形 `.pb.gz` 容易拖垮解析；各包局部编号互不相同、
递归栈又会让 cum 热点被重复放大。本项目提供一个**零第三方依赖**的剖析差分
网页：严格流式核验标准 pprof，跨包按「函数名 + 文件名 + 有序行帧」归一折叠
同栈，计算各函数的 **flat / cum 差值**，并流式导出 `目标 − 基线` 的最小合法
`.pb.gz`（剔除全零样本与无引用项，重导入结果一致）。

后端仅使用 Python 3.11 标准库（`http.server` + `gzip` + 自研 protobuf wire
解析），前端为原生 HTML/CSS/JS，无需构建。

---

## 1. 快速开始

### 方式 A：Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8080
# 可用 PPROF_PORT=9000 docker compose up --build 改端口
```

镜像构建时会运行 `scripts/make_fixtures.py`，在 `/app/fixtures` 生成全套
合法/畸形样例；容器内置健康检查。

### 方式 B：直接运行（本机已验证 Python 3.11）

```bash
python3 scripts/make_fixtures.py            # 生成 fixtures/（约 10 MiB，含 32 MiB 压测包）
python3 -m app.server --host 127.0.0.1 --port 8080
# 打开 http://127.0.0.1:8080
```

### 自检

```bash
python3 scripts/selftest.py                 # 142 项端到端检查（含 32MiB 内存子进程探针，约 85s）
python3 scripts/selftest.py --skip-memory   # 跳过内存探针
python3 -I scripts/mem_probe.py fixtures/legal-32m.pb.gz
python3 -I scripts/scenario_probe.py         # 32 轮目标包轮换：独立服务进程峰值 RSS 增量 < 24MiB
```

最近一次完整运行：**142/142 通过**。其中 4,792,417 样本 / 解压约 32 MiB 的包：

- 独立探针 RSS 增量 **≈ 0.3 MiB**（预算 24 MiB），峰值 RSS ≈ 82 MiB；
- 经真实 HTTP 服务上传导入，服务进程 RSS `21,852 kB → 22,260 kB`
  （增量 **≈ 0.4 MiB**，VmHWM 相同）。
- 轮换场景（`scenario_probe.py`，32 轮、每轮并发上传两包各 2048 个函数、
  共享 1024 个函数名、偶数轮一包含悬空位置引用、合法包逐个加入目标后删除）：
  服务进程 VmHWM 增量 **≈ 11–12 MiB**（预算 24 MiB）；轮数增至 128 轮
  仍仅 ≈ 12.4 MiB，不随轮数增长。


---

## 2. 工作台使用流程

1. **导入**：拖拽/选择一个或多个 `.pb.gz`（也可点击「⚡ 一键载入演示差分场景」
   自动上传 `demo-baseline` / `demo-target` 并分组）。
   - 内置合法样例：`legal-recursive-inline.pb.gz`（4 层递归 + 3 级内联）、
     `demo-baseline.pb.gz`、`demo-target.pb.gz`（两侧局部 ID 不同、栈归一后相同）、
     `legal-32m.pb.gz`（约 32 MiB 解压、479 万样本）。
   - 「🧪 畸形样例校验自检」会逐个上传 19 个坏包，核对错误码/偏移/压缩错因。
2. **锁定指标**：首次把包加入基线或目标时，选择该包的 `sample_type`（类型/单位）。
   会话非空后该 `(type, unit)` 全局锁定；不一致的包分组会被 409 拒绝，且不改变现态。
3. **增撤单包**：每个已导入包可「加入基线 / 加入目标 / 移出分组 / 删除」；
   基线组、目标组面板可一键撤包。一个包同一时刻只属于一个组（或在收件箱）。
4. **查看差值**：表格展示每个函数的 flat 与 cum 的基线值、目标值、`Δ=目标−基线`，
   支持搜索、仅看非零、按 Δ 排序；正数（目标更贵，疑似退化）红色。
5. **导出**：点击「⬇ 流式导出最小 .pb.gz」，浏览器直接下载
   `diff-target-minus-baseline.pb.gz`。下载走独立 chunked 流式连接，
   期间在页面增撤包不会打断下载（自检含慢速客户端并发增撤验证）。

---

## 3. 校验的 pprof 子集与错误码

解析器对 gzip 做 64 KiB 缓冲流式读取，两遍扫描：第一遍只建串表/类型/函数/位置
引用表并校验；第二遍流式解析 Sample 并立即折叠，不保留逐样本对象。两遍解码
都使用包内暂存（staging）intern，不持有会话锁，因此解码期间其他请求仍可对
现有包分组、撤组或删除；只有提交阶段才短暂加锁。

接受的标准子集（其余字段 mapping/label/comment 等在 wire 层跳过）：

- `sample_type`：type/unit 均为串表索引，数量决定 Sample 值维数；
- `sample`：`location_id` 非空、引用存在；`value` 个数必须等于 sample_type 数；
- `location`：id 非零且唯一，至少含一个有序 `line` 帧；
- `line`：`function_id`/`line` wire 类型必须为 varint，function 必须存在；
- `function`：id 非零且唯一，必须带 name(字段2) 与 filename(字段4) 索引，
  解析出的函数名/文件名非空；
- `string_table`：首项必须是 `""`，每一项严格 UTF-8 解码。

| 错误码 | 触发条件 | 报错字段 |
|---|---|---|
| `BAD_GZIP` | 非 gzip 魔数、gzip/zlib/CRC/截断错误 | `compression`（压缩错因），尽量附 `offset` |
| `DECOMPRESS_TOO_LARGE` | 解压字节 > 32 MiB（含边界内允许恰好 32 MiB） | `offset=33554432` |
| `VARINT_TOO_LONG` | varint 需要第 11 字节 | `offset`（解压流偏移） |
| `VARINT_TRUNCATED` | varint/tag 尾部断流 | `offset` |
| `SUBMSG_OVERFLOW` | 长度限定子消息声明长度越过父消息边界 | `offset`（子消息起点） |
| `TRUNCATED_FIELD` | 长度字段声明数据不足 | `offset` |
| `BAD_LINE_TYPE` | `Location.line` / `Line.function_id` / `Line.line` wire 类型错误（坏线型） | `offset` |
| `BAD_WIRE_TYPE` / `UNSUPPORTED_WIRE` | 已知字段 wire 类型不符 / 未知 wire | `offset` |
| `NON_UTF8` | 串表项非合法 UTF-8 | `offset` |
| `STRING_FIRST_NOT_EMPTY` | 串表首项不是空串 | `offset` |
| `BAD_ID` | Location/Function 缺 id、id=0、id 重号 | `offset` |
| `DANGLING_REF` | 越界串表索引、Line→Function、Sample→Location 悬空 | `offset` |
| `EMPTY_STACK` | Sample 的 `location_id` 为空 | `offset` |
| `VALUE_DIM_MISMATCH` | Sample 值维数 ≠ sample_type 数 | `offset` |
| `NO_SAMPLE_TYPE` / `BAD_FUNCTION` / `BAD_LOCATION` | 缺样本类型 / 函数缺名或文件 / 位置无行帧 | `offset` |

所有解析失败返回 **HTTP 422**：

```json
{"error":{"code":"VARINT_TOO_LONG","message":"varint 超过 10 字节上限…","offset":12}}
```

坏包在附加进会话之前就被拒绝，会话包列表与差分快照保持不变；解析异常在请求
线程内捕获，服务进程不退出（自检会在全部坏包上传后比对会话状态与 diff 字节）。

---

## 4. 归一折叠与差值语义

- **帧身份**：`(函数名, 文件名, 行号)`（不含各包局部 Function/Location ID）。
- **有序栈链**：`Sample.location_id[0]` 是叶位置（leaf）；一个 Location 的
  `Line` 按内联顺序从最内到最外；链按 `叶位置首行 → … → 根` 拼接。
  跨包只要有序帧序列相同即折叠为同一栈，值按维度求和。
- **flat**：样本值计入链首（叶位置第一行）所属函数。
- **cum**：遍历该样本整条链，同一 `(函数名,文件名)` 在**同一样本内只计一次**
  —— 递归自环（如 `parse → parse → parse`）与重复内联帧不会放大 cum。
- 分组聚合为各包折叠映射之和；`Δflat = flat_目标 − flat_基线`，
  `Δcum = cum_目标 − cum_基线`。

演示场景的手算预言（`fixtures/demo-expected.json`，自检逐项断言）：

| 函数 | Δ flat | Δ cum | 说明 |
|---|---:|---:|---|
| parse（递归栈 R，值 100→160） | +60 | +60 | 三层 parse 帧 cum 只计一次 |
| main（N，200→260） | +60 | +60 | |
| lex（新栈 J，0→70） | +70 | +70 | 目标新增热点 |
| add（内联 I 叶，50→40） | −10 | −10 | flat 取内联首行 add |
| handle（内联外层 + H 栈） | −20 | −30 | cum 合并内联样本与独立 H 栈 |

---

## 5. 导出格式与一致性

`GET /api/sessions/{id}/export` 以 HTTP chunked + gzip 流式输出
`diff-target-minus-baseline.pb.gz`，内容是**全新最小 Profile**：

- 仅 1 个 `sample_type`（会话锁定的 type/unit）；
- 每个 `目标栈和 − 基线栈和 ≠ 0` 的归一栈写 1 个 Sample（单 Location、
  按序 Line 帧），全零净栈丢弃；
- Function 按 `(name, file)` 去重，串表首项 `""` 且只含被引用字符串，
  无任何无引用项；不写 mapping/label 等多余字段；
- 序列化按小消息增量写出（`app/pprofwrite.py`），导出内存恒定。

一致性验证（自检第 5 节）：导出文件经 HTTP 重新上传到全新会话、加入目标组、
锁定同一指标后，得到的每个函数 flat/cum 差值与原会话完全一致。

---

## 6. HTTP API

| 方法与路径 | 说明 |
|---|---|
| `GET /api/health` | 存活检查 |
| `POST /api/sessions` | 创建会话 → `{id, state}` |
| `GET /api/sessions/{sid}` | 会话状态（指标锁、包摘要、基线/目标 pid 列表） |
| `POST /api/sessions/{sid}/packages?filename=x.pb.gz` | 原始请求体即 `.pb.gz`（`Content-Type: application/gzip`）；支持 `Expect: 100-continue` 与 chunked |
| `DELETE /api/sessions/{sid}/packages/{pid}` | 删除已导入包 |
| `POST /api/sessions/{sid}/assign` | `{pid, group:"baseline\|target\|null", metric?:{type,unit}}`；首次分组必须带 metric |
| `POST /api/sessions/{sid}/metric` | 显式锁定指标 `{type,unit}` |
| `GET /api/sessions/{sid}/diff` | `{metric, stats, rows:[{name,file,flat_baseline,flat_target,flat_diff,cum_*}]}` |
| `GET /api/sessions/{sid}/export` | 流式下载差分 `.pb.gz` |
| `GET /api/fixtures` | 内置样例清单（含期望错误码） |
| `GET /fixtures/{name}` | 下载内置样例 |
| `GET /` | 工作台页面 |

curl 示例：

```bash
SID=$(curl -s -X POST localhost:8080/api/sessions | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')

curl -s -X POST "localhost:8080/api/sessions/$SID/packages?filename=baseline.pb.gz" \
  -H 'Content-Type: application/gzip' --data-binary @baseline.pb.gz
# → 201 {"package":{"pid":"...","sample_types":[{"type":"samples","unit":"count"}], ...}}

curl -s -X POST "localhost:8080/api/sessions/$SID/assign" \
  -H 'Content-Type: application/json' \
  -d '{"pid":"<pid>","group":"baseline","metric":{"type":"samples","unit":"count"}}'

curl -OJ "localhost:8080/api/sessions/$SID/export"
```

会话保存在服务进程内存中（线程安全；导出时取不可变快照后释放锁，因此慢速
下载期间的增撤包不会影响在途导出，也不会被其阻塞）。重启容器即清空。

---

## 7. 目录结构

```
app/
  pprofio.py      # 缓冲流式 gzip + protobuf wire 严格解析、两遍扫描、全部错误码
  engine.py       # 会话/指标锁、引用计数全局帧 intern、跨包折叠、flat/cum 聚合、不可变快照
  pprofwrite.py   # 最小差分 Profile 的流式 gzip 导出
  server.py       # stdlib ThreadingHTTPServer：JSON API、上传落盘、chunked 导出、静态页
  web/            # index.html + styles.css + app.js（原生前端）
scripts/
  make_fixtures.py  # 生成全部合法/畸形夹具与 demo 预言、manifest.json
  mem_probe.py      # 新进程导入 32MiB 包的 RSS 增量探针
  scenario_probe.py # 32 轮目标包轮换（并发上传/分组/删除）的服务进程峰值 RSS 探针
  selftest.py       # 142 项端到端自检
fixtures/           # 生成的样例（Docker 构建时重新生成）
Dockerfile / docker-compose.yml / .dockerignore
```

## 8. 设计备注

- **内存**：上传先 spool 到临时文件，解析不落全量解压字节；解析器两遍扫描且
  第二遍边解析边聚合，会话只保留每包每维度的折叠字典与全局帧表，内存随
  「当前存在的包的唯一栈/函数数」而非样本数或历史导入量增长。
- **轮换不泄漏**：全局帧/函数表按包引用计数。解码在包内暂存 intern 中进行、
  不持会话锁，提交时才在短临界区内映射为会话全局 id 并各取一次引用；
  删除包时释放引用，计数归零的条目进入空闲表复用。全局 id 单调分配且
  **从不改写**，因此仍被引用的函数 `gfn` 在增删轮换中保持稳定，而持久会话
  反复轮换目标包时内存只与现存包成正比。
- **健壮性**：`ThreadingHTTPServer` + 每请求线程；所有输入异常被分类为结构化
  4xx/5xx，坏输入不会杀死进程；上传成功后才挂入会话。
- **可移植**：无第三方依赖，`python:3.11-slim` 即可构建；前端无 CDN/构建步骤，
  离线可用。
