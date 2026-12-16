# 受信目录和采购折扣导入

`supply-feed` 从标准输入接收一个带 HMAC 的完整文档。适用于能提供下述格式的供应端或受信采集器。只处理一份文档，不发出网络请求。该工具没有七牛私有采购接口凭据。公开价、未签名清单和测试比例都不能证明实际采购成本。

## 部署

1. 使用同一业务库，先在启用容量控制的配置下执行 `relay-migrate`。用 `relay-capacity` 登记供应商、平台、渠道与限制。为需要上架的模型先发布渠道生效售价。
2. 在 Pricing 工作区执行 `cargo build --offline --locked --bin supply-feed`。由迁移角色提供受保护的 `DATABASE_URL`，执行 `supply-feed --migrate`。版本写入独立的 `_pricing_feed_sqlx_migrations`，原迁移链不变。
3. 将授权文件存放在受限目录中。使用 Unix 普通文件，权限 0400 或 0600，最大 8192 字节。每个来源、渠道、用途及折扣范围分别配置独立的 32 字节随机密钥。授权文件由运营方管理，不能从供应端接收。
4. 使用有业务写权限的运营账号执行 `supply-feed /private/policy.json < signed-input`。禁止将密钥、授权文件或数据库连接串放入诊断输出。提交结果不明时重放同一文档，并检查 `pricing_feed_history`。网关读取同一库内的 `catalog` 与生效价格。

## 线格式

标准输入最多 4 MiB。前 64 字节是十六进制 HMAC-SHA256，随后一个换行符和 UTF-8 JSON 正文。HMAC 覆盖换行符之后的所有原始字节。以下为模板，占位符由部署方填写。

```json
{"source":"supplier-export","channel":"primary","account_sha256":"<渠道登记账号 UTF-8 字节的 SHA-256 十六进制>","stream":"catalog","scope_model":"","key_hex":"<32 字节密钥的十六进制>","max_age_ms":180000}
```

正文中的 `issued_ms`、`expires_ms` 为 Unix 毫秒。示例中的时间仅说明格式，应按实际采集时刻生成。

```json
{
  "schema":"burncloud.supply.v1",
  "source":"supplier-export",
  "channel":"primary",
  "account_sha256":"<与授权文件、数据库相同的账号摘要>",
  "revision":1,
  "issued_ms":1735689600000,
  "expires_ms":1735689660000,
  "payload":{"catalog":{"success":true,"complete":true,"total":1,"page_count":1,
    "pages":[{"number":1,"routes":[{"model":"gpt-4o","upstream":"gpt-4o","max_output_tokens":1024}]}]}}
}
```

完整空目录要求 `total=0`、`page_count=1`、`pages=[{"number":1,"routes":[]}]` 及两个成功标志。仅覆盖本渠道。缺页、重复模型、名称不一致、无生效售价、同版本不同正文、旧版本、超期或验签失败均拒绝整批。模型名仅支持已确认的同名映射，使用此入口的渠道须确保网关没有冲突别名。空目录不是超时或错误的默认值。签名方必须独立核实成功状态、分页与总数，若受信来源自行错误声明完整，接收端无法推断真实供应状态。

折扣使用独立的 `stream=discount` 授权文件，将正文的 `payload` 替换为 `{"discount":{"scope_model":"gpt-4o","numerator":8,"denominator":10}}`。精确匹配授权模型；空字符串表示整条渠道。比例为 0 到 1 的有理数，分母必须为正。缺失的比例不产生折扣记录。折扣版本从本次入库的数据库时刻起生效，后续候选计算可引用该版本。不会回写已有交易，也不会自动确认新的售价。有效期只限制文档接收，折扣失效须由更新版本明确替换。

## 事务和边界

来源版本按渠道、用途、折扣模型递增。重复的同版本同内容只确认结果。使用数据库时钟，在提交前再检查文档有效期。并发变更按登记行串行处理。发布时短暂锁定目录写入，非空目录也会暂时阻止修改生效价。锁等待上限 5 秒，未作高吞吐验证。目录、上下架日志、来源摘要或折扣行写入失败时整笔回滚。切换到本入口后，应停止同渠道的旧目录写入任务，避免多个写入器相互覆盖。

根目录 `bin/supply13_test.py` 使用双渠道本地网关、临时账号和本机 PostgreSQL。构建 Router 工作区的 `relay-server`、`relay-capacity`、`relay-pricing`、`relay-migrate` 及本工具，共用 `CARGO_TARGET_DIR`。设置 `ROOT` 为根目录，执行 `bash bin/postgres python3 bin/supply13_test.py`。
