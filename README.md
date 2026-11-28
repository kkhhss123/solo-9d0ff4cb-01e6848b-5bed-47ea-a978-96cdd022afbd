# 归档查看器 · 支持单段 Range 的 HTTP 缓存代理

归档查看器读取诊断 ZIP 内单个文件时只需少数字节段。本项目用 FastAPI
实现一个 HTTP 缓存代理：按源站当前的**强 ETag**定位缓存版本，只回源补齐
本次请求缺失的字节区间，校验通过后才返回 `206`、强 ETag 与
`Content-Range`。

## 组件

| 组件 | 文件 | 端口 | 说明 |
| --- | --- | --- | --- |
| 样例源站 | `app/origin_server.py` | 8080 | 20 KB 确定性样例文件，强 ETag，可换版、加延迟、注入坏回包、查询回源记录 |
| 缓存代理 | `app/proxy_server.py` | 8000 | 分段缓存 + 缺段回源 + 严格校验，`/docs` 可直接试读 |

## 启动（Docker Compose）

```bash
docker compose up --build
# 代理:   http://localhost:8000/docs
# 源站:   http://localhost:8080/docs
```

无 Docker 守护进程的环境可用等价的本地进程方式（依赖装在用户目录，
见文末"本地开发"）：

```bash
./scripts/dev_server.sh start
```

## 缓存与回源语义

- **按 `(路径, 强 ETag)` 分版本缓存**：换版后旧版本缓存仍保留，回滚可直接命中。
- **分段存储**：每个版本维护有序字节段列表，自动合并相邻/重叠段。
- **只补缺失区间**：请求区间已完全覆盖 → `X-Cache: HIT` 直接返回；
  部分覆盖 → `PARTIAL`，仅对缺口发 Range；完全没有 → `MISS`。
- **慢回源不阻塞命中请求**：网络请求在每文件锁之外执行；已完全命中的
  区间即使同文件其他补段很慢也立即返回。
- **同区间并发合并**：相同 `(路径, ETag, 起, 止)` 的在途补段只回源一次，
  其余请求等待同一 Future。
- **严格校验后才入缓存**：
  - 必须是 `206`，ETag 与所选版本的强 ETag 完全一致；
  - `Content-Range` 的起止与总长度、响应体长度必须与请求区间逐字节吻合；
  - 区间或长度不符 → `502 + Retry-After`，**响应不入缓存**；
  - 源站按 RFC 7233 以 `200` 返回整体新表示（If-Range 失配）时，校验
    ETag/长度后整体入缓存并按新版本作答；
  - ETag 与所选版本不符的 `206` → 按新版本元数据重试，超过
    `MAX_VERSION_RETRIES`（默认 2）仍不一致 → `503 + Retry-After` 可重试错误。
- 响应头始终回传源站强 ETag 与对应 `Content-Range`，拼齐同一版本正文后
  才返回 `206`。
- 仅支持单段 `Range`；多段或语法错误返回 `400`，超界返回 `416`。

## 源站管理接口（`/__admin`，见 `/docs`）

| 接口 | 作用 |
| --- | --- |
| `POST /__admin/version` `{"version": N}` | 切换文件版本（ETag 随之变化） |
| `POST /__admin/delay` `{"seconds": S, "count": C}` | Range 回复延迟；`count=0` 表示每次都延迟 |
| `POST /__admin/corrupt` `{"count": N}` | 接下来 N 个 206 的响应体长度与 Content-Range 不符 |
| `POST /__admin/wrong-etag` `{"count": N}` | 接下来 N 个 206 携带不一致的强 ETag |
| `GET /__admin/requests` | 查询源站实际收到的每条请求（含 Range/If-Range、状态、备注） |
| `DELETE /__admin/requests` | 清空回源记录 |
| `GET /__admin/state` | 当前版本、ETag、延迟/注入预算 |

代理侧：`GET /__proxy/cache` 查看分段缓存，`POST /__proxy/cache/clear` 清空。

## 整包回源用量 API（`/__proxy/origin-usage`）

归档换版后，源站可能对代理的单段 `Range` GET 回以整包 `200`（If-Range
失配）。代理为这类整包回源单独记账，值班员按归档路径查询：

```
GET /__proxy/origin-usage?path=/files/sample.bin
```

返回 `pending`（待结算）与 `settled`（最近 20 笔已结算，按时间倒序）两组。

记账规则：

- **每次由单段 Range GET 触发、且完整收到并校验通过的 200 单独记一笔**；
  同一个读取拿到多份整包时各有独立账目。发起回源时先登记为 `reserved`
  （可在 `pending` 中看到在途流量），完整收到后转 `received`；非 200、校验
  失败或出错的回源会被 `abandoned`，不进待结算也不进历史。
- **共用补段的等待者复用同一份校验通过的整包**：相同 `(路径, ETag, 起, 止)`
  的在途补段只回源一次，所有等待者挂到同一笔账目，并各自按自己的区间作答。
- **只有成功返回的 206 GET 正文才计入已用**（HEAD、4xx/5xx 不计）；响应区间
  记给实际选用的那份整包，同一整包上多个等待者的重叠区间取并集，只算一次。
- **所有相关读取结束后才结算**实收（`received_bytes`）、已用（`used_bytes`）
  和未用（`unused_bytes = received - used`），随后代理才照常应答。
- 每个归档路径的已结算历史保留最近 20 笔；不同路径的账目互相独立。
  账目保存在独立于分段缓存的内存结构中，清空缓存不会清账。

条目字段：`id`、`path`、`state`（reserved/received/settled/abandoned）、
`etag`、`trigger_range`（触发整包的 Range）、`received_bytes`、`used_bytes`、
`unused_bytes`、`usage_intervals`（各等待者作答区间）、`pending_readers`、
`reserved_at`/`settled_at`。

## 在 /docs 试读

1. 打开 `http://localhost:8000/docs`，对 `GET /{path}` 填 `path=files/sample.bin`，
   加请求头 `Range: bytes=0-999`，Execute 后可见 `206`、ETag、Content-Range 与 `X-Cache`。
2. 再发 `Range: bytes=500-1500` → `X-Cache: HIT`；发更大的区间 → `PARTIAL`。
3. 打开 `http://localhost:8080/__admin/requests` 核对源站实际收到的 Range 头，
   确认只回源了缺失子区间。

## 测试

```bash
./scripts/dev_server.sh start
python3 -I scripts/e2e_test.py      # 原有缓存/回源语义回归（42 项断言）
python3 -I scripts/ledger_demo.py   # 整包回源记账演示与自测（35 项断言）
```

`e2e_test.py` 覆盖：后缀/开区间、MISS/PARTIAL/HIT、缺段只回源缺口、慢补段期间
命中不阻塞、换版与回滚、补段中换版的新版重取、持续不一致的可重试 503、坏区间
不入缓存、400/416、整文件 GET、HEAD、404、并发同区间合并。

`ledger_demo.py` 覆盖：换版后并发等待者共用同一整包且重叠区间只算一次、一个读取
拿到多份整包时各自独立记账且只有选用的一份计已用、待结算（reserved）可在读取
在途时查询、读取结束后实收/已用/未用才结算、每路径历史只留最近 20 笔、普通
GET/HEAD、失败读取与坏回包均不记账、缺 path 参数返回 422。

## 本地开发（无 Docker 时）

```bash
# 依赖安装到工作区用户目录，不污染系统 Python
PYTHONUSERBASE=$PWD/pyuser python3 get-pip.py --user --break-system-packages
PYTHONUSERBASE=$PWD/pyuser python3 -m pip install --user --break-system-packages -r requirements.txt
./scripts/dev_server.sh start   # stop|restart|status
```

## 可配置环境变量（代理）

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `UPSTREAM_BASE` | `http://origin:8080` | 源站基址 |
| `UPSTREAM_TIMEOUT` | `30` | 单次回源超时（秒） |
| `MAX_VERSIONS_PER_FILE` | `5` | 每文件保留的版本数，LRU 淘汰 |
| `MAX_CACHE_BYTES` | `16777216` | 缓存字节上限，按最久未访问淘汰 |
