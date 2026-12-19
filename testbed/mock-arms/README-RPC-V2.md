<style>*{color:#000000!important}body,p,li,td,pre,code,a{font-family:SimSun,'宋体',serif}h1,h2,h3,th{font-family:SimHei,'黑体',sans-serif}</style>

# ARMS 应用监控官方契约模拟 V2

新增模式 `ARMS_APP_20190808_V2`，API 2019-08-08；默认仍为 `LEGACY_V1`。旧 Data.Spans、SIMULATED_CLIENT、peer_service 样本保持旧模式，不作为官方字段证据。官方模式只允许绑定 127.0.0.1，拒绝 9410，测试使用随机端口 0。不要对既有服务发送 reset/scenario 或启停操作。

仅在另行明确运行自有模拟服务时使用：

```powershell
java -jar <新候选>/mock/testbed/mock-arms/target/mock-arms-0.1.0-SNAPSHOT-all.jar --bind 127.0.0.1 --port 29411 --contract-mode ARMS_APP_20190808_V2 --expected-access-key-id rpc-mock-fake-id
```

29411 是说明用专用端口，不是探测或占用许可；如已占用，应改为另一个明确空闲端口并同步配置。当前任务只运行测试进程内临时 mock，不执行上面独立服务命令。

请求要求 POST `/`，Action 为 SearchTracesByPage/GetTrace，Version=2019-08-08，RegionId=cn-hangzhou。校验官方参数、30/非30位 TraceID 的条件时间、页大小上限及签名公共字段形状。签名算法由调用方官方 SDK 产生；模拟器检查签名存在、算法标记和假 AK，可检测调用路径缺签名，**不验证云端 RAM、AK 有效性、STS、权限传播或签名防重放**。测试另用 SDK composer/signer 复算签名；这也不等于云端认证。

标准样本位于 OfficialArmsContract；摘要 `src/main/resources/scenarios/arms-app-20190808-v2-contract.json`。时间和 ID 由固定查询起点派生。页大小2时正常搜索3条、2页；每 Trace 顶层5条 Span，分页2/2/1/0，Children 与平铺条目有一个同内容重复；去重后每 Trace5条，详情共15条，加搜索3条，共18个标准事件、14次 HTTP。详情时间保留在搜索窗口之前一分钟。FULL_BOUNDARY 为4条 Trace/18次请求/24事件；PAGINATED 为5条/23次/30事件；EMPTY 为1次请求/0事件。

场景控制仅对本次拥有的模拟器：POST `/__admin/scenario`，JSON 如 `{"scenario":"REPEATED_PAGE","times":20,"target_action":"GetTrace"}`。支持 `target_action`、`page_number`、`trace_id` 精确选择和有限次数；查询 `/__admin/requests` 只返回白名单摘要。NORMAL、EMPTY、PAGINATED、FULL_BOUNDARY、DUPLICATE_RECORDS、EMPTY_DETAIL、NESTED_CHILDREN、REPEATED_PAGE、PARTIAL_PAGE、TRUNCATED、SPAN_CONFLICT、RATE_LIMITED(429)、SERVER_ERROR(500)、DELAY（delay_millis）、MALFORMED_JSON、INVALID_SCHEMA、BUSINESS_ERROR（HTTP200业务错误）、OVERSIZED、UNKNOWN_LENGTH、CHUNKED_OVERSIZED、REDIRECT 均可重复设置。正常响应没有私有完成字段；故障场景中的截断标志用于明确阻断。请求日志不保存 AK、Signature、Nonce、Authorization、Tag值、TraceID 或响应正文。

官方应用监控 GetTrace 文档的 Timestamp 示例混有秒/毫秒，Children 示例混有对象数组与嵌套数组。本模拟器固定使用毫秒和可递归数组；适配器显式选择毫秒版本，拒绝猜测秒级输入。云端详情没有总数或完成标记；模拟器的末尾空页只证明模拟数据集完整，不能证明云端静默截断、采样、数据迟到/保留、跨窗口范围或并发变化。真实 ARMS 和正式调用 Profile 仍未验证。

本次 Java21、缓存和 `mvn -o` 证据、普通 Ingest 装配、单窗口命令及主仓库报告见 `D:/Project/MicroService/control-center/docs/实施记录/arms-embedded/ARMS-RPC-ADAPTER-01.md`。
