# 受信目录和采购折扣导入

`supply-feed` 从标准输入接收一个带 HMAC 的完整文档。适用于能提供下述格式的供应端或受信采集器。默认每次处理一份文档，也可定时读取本地签名文件。网络采集由受信采集器承担。该工具没有七牛私有采购接口凭据。公开价、未签名清单和测试比例都不能证明实际采购成本。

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

折扣使用独立的 `stream=discount` 授权文件，将正文的 `payload` 替换为 `{"discount":{"scope_model":"gpt-4o","numerator":8,"denominator":10}}`。精确匹配授权模型；空字符串表示整条渠道。比例为 0 到 1 的有理数，分母必须为正。缺失的比例不产生折扣记录。折扣版本从本次入库的数据库时刻起生效，后续候选计算可引用该版本。不会回写已有交易，也不会自动确认新的售价。折扣文档有效期只限制接收时点，失效须由更新版本明确替换。

## 事务和边界

来源版本按渠道、用途、折扣模型递增。重复的同版本同内容只确认结果。使用数据库时钟，在提交前再检查文档有效期。并发变更按登记行串行处理。发布时短暂锁定目录写入，非空目录也会暂时阻止修改生效价。锁等待上限 5 秒，未作高吞吐验证。目录、上下架日志、来源摘要或折扣行写入失败时整笔回滚。切换到本入口后，应停止同渠道的旧目录写入任务，避免多个写入器相互覆盖。

根目录 `bin/supply13_test.py` 使用双渠道本地网关、临时账号和本机 PostgreSQL。构建 Router 工作区的 `relay-server`、`relay-capacity`、`relay-pricing`、`relay-migrate` 及本工具，共用 `CARGO_TARGET_DIR`。设置 `ROOT` 为根目录，执行 `bash bin/postgres python3 bin/supply13_test.py`。

## 原文定价与签名审批

同渠道先导入已核实的折扣，再发送独立签名的官网原文。授权文件的 `stream` 为 `openai`，`scope_model` 为官网名。正文中的 `payload` 格式如下。

```json
{"openai":{"model":"gpt-4o","url":"https://developers.openai.com/api/docs/pricing.md","effective_ms":1735689599000,"markdown":"<完整原文>"}}
```

签发者负责证明官网原文和来源生效时刻。网页没有给出生效时刻时，应取得授权依据，禁止直接使用采集时刻推定。原文在业务库存储摘要和网址，原始证据由签发者保留。只支持可无损转换的标准美元费率。按模型折扣优先、渠道折扣其次取值，需要已验证的签名记录。零折扣比例不能产生可售版本。T-0045 的规则按渠道进价加 5%，每种单价每一步按整数纳单位向上取整。未登记缓存价时保留约定的 0 标记。采购估价不代表供应商实际结算额。

使用现有定价保护规则。变价达到 50% 等异常时返回 `pending`、原因和 `proposal`。独立审核人核对 `pricing_feed_proposals`、来源版本及原始资料后使用另一密钥签名。授权文件指定 `stream=review`、官网名和唯一审核人 `source`。确认样例如下，拒绝使用 `false`。

```json
{"review":{"model":"gpt-4o","proposal":"<返回的标识>","approve":true}}
```

确认从决定时刻生效。已过原文授权期限、已被更新版本替代、折扣或渠道账号已变的候选均不能确认。新折扣生效后，采集器应重新发送对应官网原文，使用更高文档版本及相同的官网生效时刻。已管理的渠道模型会拒绝旧全价更新器直接写售价。需停止同模型的旧更新任务，以免其写入其他官网版本。审批由此工具执行，与原控制台待审表相互独立。

## 七牛格式与定时读取

对于 `stream=qiniu`，授权文件增加 `mappings` 数组，每项给出 `model` 和 `upstream`。两列分别唯一。正文使用 `{"qiniu":{"raw":"<完整清单原文>","total":1,"success":true,"complete":true}}`。总数计入不可用模型。所有在售条目都必须有映射、正输出上限和生效售价。不能用未获授权的公开清单直接发布。与普通目录共用版本序列。切换到受管映射后只能以此渠道的受管快照更新，普通目录流不能覆盖。须使用含 `_supply_names_sqlx_migrations` 的新版网关。上游别名与网关配置冲突时会拒绝调用。

`supply-feed --watch /private/policy.json /private/signed-input` 每秒读取一次最新的本地普通文件。采集器应在受限目录原子替换该文件，只在前一版确认后发布下一版。相同版本重放无写入。输入错误保留原有售价并重试。仅限本机受控目录，未验证网络挂载、持续高负载或跨机传输。

## 账单来源和历史查价

运营方使用只读业务库角色。通过标准输入向 `supply-feed --trace` 提供 `{"account":"<客户号>","request":"<账单请求号>"}`。向 `supply-feed --at` 提供 `{"platform":"openai","channel":"primary","model":"gpt-4o","at":1735689610000}`。查不到完整的签名来源或属于旧版全价数据时均拒绝。运营结果含采购数据，不可向客户公开。

用同一构建目录增加 `burncloud-console`，从交付包根目录运行 `bash bin/postgres python3 bin/supply14.py`。默认回放仓库样本。设置 `SUPPLY14_OPENAI` 可回放第十三轮公网页面存档，脚本校验固定摘要。两个模式都只使用本地测试折扣与本地授权时刻。
