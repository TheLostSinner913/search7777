# 海运集装箱货代系统实施计划

## 项目概述
搭建一个完整的海运集装箱货代系统，包括订单管理、船期查询、集装箱跟踪、费用计算、单证管理等核心功能。

## 技术架构
- **后端**: Spring Boot 2.5.3 + MyBatis Plus + MySQL
- **缓存**: Redis + Redisson
- **消息队列**: RabbitMQ
- **任务调度**: PowerJob
- **前端**: HTML + CSS + JavaScript (或Vue.js)
- **文档**: POI (Excel处理)
- **通讯**: WebSocket实时通讯

## 实施步骤

### 阶段1: 核心数据模型设计 (第1-2周)

#### 步骤1: 创建数据库表结构 - Done
- 客户信息表 (customer) ✓
- 订单主表 (booking_order) ✓
- 集装箱信息表 (container) ✓
- 船期表 (sailing_schedule) ✓
- 费用明细表 (fee_detail) ✓
- 单证表 (document) ✓
- 港口信息表 (port) ✓
- 承运商信息表 (carrier) ✓
- 系统用户表 (sys_user) ✓
- 操作日志表 (operation_log) ✓

**步骤总结**：完成了货代系统的完整数据库设计，包含10个核心表结构，涵盖客户管理、订单管理、船期管理、集装箱跟踪、费用管理、单证管理等核心业务功能。已插入基础数据包括默认管理员用户、常用港口和船公司信息。

#### 步骤2: 创建实体类和数据访问层
- 实体类 (Entity)
- 数据访问层 (Mapper)
- 服务层接口 (Service)

### 阶段2: 核心业务功能开发 (第3-6周)

#### 步骤3: 订单管理模块
- 订单创建、修改、删除
- 订单状态跟踪
- 订单查询和搜索

#### 步骤4: 船期管理模块
- 船期信息维护
- 船期查询API
- 船期变更通知

#### 步骤5: 集装箱管理模块
- 集装箱分配
- 集装箱状态跟踪
- 集装箱位置更新

#### 步骤6: 费用管理模块
- 费用计算引擎
- 费用明细管理
- 费用结算

### 阶段3: 高级功能开发 (第7-9周)

#### 步骤7: 单证管理模块
- 提单管理
- 报关单管理
- 其他单证管理

#### 步骤8: 客户门户
- 客户登录系统
- 订单查询界面
- 实时状态推送

#### 步骤9: 报表和统计
- 业务报表生成
- 数据统计分析
- Excel导入导出

### 阶段4: 系统集成和优化 (第10-12周)

#### 步骤10: 外部系统集成
- 船公司API集成
- 港口EDI系统
- 海关系统接口

#### 步骤11: 性能优化
- 数据库优化
- 缓存策略
- 并发处理

#### 步骤12: 测试和部署
- 单元测试
- 集成测试
- 生产环境部署

## 当前状态
项目初始化完成，基础框架搭建完毕。

## 变更记录

### 2026-02-02 RestTemplate 启动失败修复

问题现象：应用启动时报错 `NoClassDefFoundError: org/apache/http/protocol/HttpContext`，导致 `restTemplate` Bean 创建失败，进而引起 `akamaiNOProxy` 等依赖注入失败。

原因：`AppConfig.restTemplate()` 使用了 `HttpComponentsClientHttpRequestFactory`，该工厂需要 Apache HttpClient 4.x（`org.apache.http.*`，包含 `HttpContext`）的运行时依赖；当前 `pom.xml` 未显式引入该依赖，打包后运行环境缺少对应类。

修复：在 `pom.xml` 增加依赖：

- groupId: `org.apache.httpcomponents`
- artifactId: `httpclient`

构建验证：本地执行 `mvn -DskipTests package` 可正常通过。

### 2026-02-02 abck 接口读取超时调整

问题现象：调用 `POST http://localhost:8888/abck` 时发生 `SocketTimeoutException: Read timed out`。

原因：默认 `RestTemplate` 的 readTimeout 为 8 秒，接口在高负载或本地服务响应较慢时会触发读取超时。

修复：仅对 `abck` 请求延长读取超时到 15 秒，避免影响系统其他 HTTP 调用。

- 在 `AppConfig` 新增 `abckRestTemplate`（readTimeout=15000ms），并将默认 `restTemplate` 标记为 `@Primary`。
- 在 `AkamaiNOProxy` 构造注入处使用 `@Qualifier("abckRestTemplate")`，确保 akamai 相关请求走专用超时配置。

## 下一步行动
开始执行步骤1：创建数据库表结构