# IoTDB Kafka Connect Sink

[English](README.md) | 中文

一个 Kafka Connect sink 连接器，通过对应的 REST tablet API 将 Kafka 记录批量写入 IoTDB Tree 或 Table 模型。

[![CI](https://github.com/iotdb-ecosystem/iotdb-kafka-connect/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/iotdb-kafka-connect/actions/workflows/ci.yml)

## 功能说明

- 把记录合并成最多 `iotdb.batch.size` 行的 tablet，并根据 `iotdb.model` 选择写入接口（默认为 `table`）。
- Table 模式使用 `/rest/table/v1/insertTablet`，Tree 模式使用 `/rest/v1/insertTablet`；Tree 批次写入配置的设备路径，且列类别必须全部为 `FIELD`。
- 当 `iotdb.auto.create=true` 时，通过所选模式的 `nonQuery` 接口创建 Table schema，或创建 Tree 数据库及测点。
- 传输错误最多重试 `iotdb.max.retries` 次；服务端错误会让 task 失败，而不是静默丢弃这一批数据。

## 兼容性

| IoTDB 版本 | 数据模型 | 协议 | JDK |
|---|---|---|---|
| 2.x | Tree 与 Table | HTTP REST（`/rest/v1/insertTablet`、`/rest/v1/nonQuery`、`/rest/table/v1/insertTablet`、`/rest/table/v1/nonQuery`） | Java 8 及以上 |

- Kafka Connect API 3.7（`connect-api` 3.7.0）由 worker 提供，不打入归档包。
- 请求使用 HTTP Basic 认证，并按 `iotdb.timeout.ms` 设置单次请求超时。

## 构建

前置条件：JDK 8 及以上、Maven 3.8 及以上。CI 使用 Temurin 8 构建。

```sh
git clone https://github.com/iotdb-ecosystem/iotdb-kafka-connect.git
cd iotdb-kafka-connect
mvn -B -ntp verify
```

构建产出 shaded 插件包 `target/kafka-connect-iotdb.jar`；除 Connect API 之外的所有运行时依赖都在这一个包内。

## 测试

```sh
mvn -B -ntp verify
```

单元测试会启动本地 HTTP 服务器，因此不需要 Kafka worker，也不需要 IoTDB 实例；这正是 CI 执行的命令。真实往返测试 `IoTDBRoundTripTest` 只有在 `IOTDB_TEST_URL`、`IOTDB_TEST_USER`、`IOTDB_TEST_PASSWORD` 指向独立测试服务时才运行，否则跳过。

## 配置

| 配置项 | 默认值 | 含义 |
|---|---|---|
| `iotdb.url` | 必填 | IoTDB REST 服务的基础 URL |
| `iotdb.user`、`iotdb.password` | 必填 | Basic 认证凭据 |
| `iotdb.model` | `table` | `table` 或 `tree` |
| `iotdb.database` | 必填 | Table 数据库，或 Tree 模式的 root 限定路径，例如 `root.factory` |
| `iotdb.table` | 空 | Table 模式下必填的目标表 |
| `iotdb.device` | 空 | Tree 模式下必填的相对设备路径，例如 `workshop.sensor1` |
| `iotdb.columns` | 必填 | 逗号分隔的 `名称:类型:类别` 列定义 |
| `iotdb.time.field` | `ts` | 保存时间戳的 JSON 字段；留空则使用 Kafka 记录时间戳 |
| `iotdb.timestamp.precision` | `ms` | `ms`、`us` 或 `ns`，需与服务端一致 |
| `iotdb.auto.create` | `false` | 数据库和表不存在时自动创建 |
| `iotdb.batch.size` | `250` | 单个 tablet 的最大行数（1-10000） |
| `iotdb.timeout.ms` | `10000` | 单次请求的连接与读取超时 |
| `iotdb.max.retries` | `2` | 传输错误后的重试次数 |
| `iotdb.retry.backoff.ms` | `250` | 重试间隔 |

```properties
name=iotdb-sink
connector.class=io.github.wendaoji.iotdb.IoTDBSinkConnector
tasks.max=1
topics=measurements
iotdb.url=https://localhost:18080
iotdb.user=root
iotdb.password=replace-with-secret
iotdb.model=table
iotdb.database=telemetry
iotdb.table=meters
iotdb.columns=device:STRING:TAG,current:DOUBLE:FIELD
```

记录可以是 JSON 文本、JSON 字节、Map 或 Connect `Struct`。列类型支持 `STRING`、`TEXT`、`BOOLEAN`、`INT32`、`INT64`、`FLOAT`、`DOUBLE`、`TIMESTAMP` 与 `DATE`；至少要有一个 `FIELD`。

Tree 模式请设置 `iotdb.model=tree`，将 `iotdb.database` 设为类似 `root.factory` 的 root 限定路径，将 `iotdb.device` 设为相对设备路径，保持 `iotdb.table` 为空，并将 `iotdb.columns` 中每列的类别设为 `FIELD`。

## 使用

```sh
mkdir -p /opt/kafka/plugins/iotdb
cp target/kafka-connect-iotdb.jar /opt/kafka/plugins/iotdb/
# 在 worker 配置中把 /opt/kafka/plugins/iotdb 加入 plugin.path，然后：
connect-standalone.sh config/connect-standalone.properties config/connect-iotdb.properties
```

## 项目状态

上游候选项目。计划进入 apache/iotdb-extras 的 `connectors/` 目录；apache/iotdb-extras 的维护者欢迎接收本代码——请提交 issue，我们会转移代码或共同维护。

## 许可证

Apache-2.0，详见 [LICENSE](LICENSE)。

