# serverA 内部基础服务部署

当前发布目标为单容器、单进程 qs-ai：HTTP运维端点、mTLS gRPC、生成、评测及事务owner/Checker/订阅共享生命周期和连接池。M3生产已使用最终事务链路；旧Relay备选代码仍待M4清理，不代表当前运行选择。常驻入口要求 MQ；readiness 同时检查组件和数据库，部署另核对 schema、镜像版本、TLS 与 MQ 密钥。具体生产运行状态由本次准确版本的部署证据确认。

M4 的主机部署及恢复入口在密钥/数据库预检、迁移和停止服务前，先按冻结 revision 调用已安装的固定摘要 root 材料验证器。缺工具、审核计划、文件或权限/角色/版本/内容冲突直接拒绝；原 state 和运行服务保留。只读验证不复制文件、不切换指针、不再次获取父部署锁，也不依赖旧 M3 来源目录。root 只执行 `/opt/fangcun-m4/material-tools/<固定摘要>.py --verify-installed`，上传的主机脚本仍以部署用户运行。工具和原材料须由 infra 先行准备；源码合并不代表生产安装或恢复自动 CD，进度见 [M4 总表](https://github.com/FangcunMount/infra/blob/main/docs/server/rocketmq-m4-execution.md)。

## 工作流

[Deploy serverA](../../.github/workflows/deploy.yml) 使用 GitHub runner 构建 linux/amd64 镜像并发布 ACR，qlume 组 Mac mini runner 导出镜像，以固定主机公钥验证 SSH 后上传 serverA。服务器校验镜像归档摘要、镜像 ID、架构与提交标签，再迁移、启动并核对运行版本。

手动操作要求工作流运行于 main；revision 留空选择当前提交，也可填写 main 上已通过 push CI 的完整 SHA。operation=rollback 恢复 serverA 记录的上一成功发布。普通镜像回滚仅在数据库匹配旧镜像head和存储布局时允许。0038/0040任一方向必须进入[双向全量数据转换](../../docs/04-接口与运维/09-模块数据表与双向迁移.md)，完整保留当前新增事实。

[原 Schema maintenance serverA](https://github.com/FangcunMount/qs-ai/blob/c8c52e7ead4f8c601bdb437bc85a86786b3619a3/.github/workflows/schema-maintenance.yml) 是已完成的 0038/0040 结构切换入口，2026-10-28 已从 Actions 退役。当前应用发布继续使用 `deploy.yml`；未来数据库结构变更需另行冻结当前事实与执行计划，不能重用旧维护上下文。以下保留原批次操作说明供核验：手动依次执行 preflight、prepare、rehearse、switch，恢复使用 rollback，status 只读查询。每次保持相同 maintenance_id 和已通过 main CI 的完整 revision；prepare 中断后填写第一次生成的 release ID 继续，不重新构建或替换已绑定镜像。候选镜像准备不更新部署基线，切换完成并核验运行时后才更新 state.json。维护窗口内暂停自动部署。

自动发布由 main 的 checks 成功触发，同时要求仓库变量 AUTO_DEPLOY_ENABLED=true；是否已启用需读取仓库当前设置。并发部署串行，serverA 另外使用文件锁防止手动操作重叠。

## 配置

复用组织 Secrets：MYSQL_HOST、MYSQL_PORT、ALIYUN_ACR_REGISTRY、ALIYUN_ACR_NAMESPACE、ALIYUN_ACR_USERNAME、ALIYUN_ACR_PASSWORD、SVRA_HOST、SVRA_USERNAME、SVRA_SSH_PORT，以及优先使用的 SVR_MINI_SSH_KEY（缺失时用 SVRA_SSH_KEY）。serverA 优先使用组织变量 SVRA_PUBLIC_HOST；地址、用户、端口支持同名仓库变量覆盖。Mac mini 采用隔离的 Docker auth 文件，避免触发 macOS Keychain。

仓库 Secrets：MYSQL_DATABASE、MYSQL_USERNAME、MYSQL_PASSWORD。MYSQL_DBNAME 为数据库名兼容项，两者均配置却不一致时拒绝发布。连接 URL 由 SQLAlchemy 构造，不需要另建 QS_AI_DATABASE_URL Secret。

production Environment 的维护 Secrets 为 MYSQL_MAINTENANCE_USERNAME、MYSQL_MAINTENANCE_PASSWORD。它们保存独立迁移账号，RDS 地址和源库复用已绑定的生产 release 配置。维护权限在 RDS 授予，Secrets 不会自动增加账号权限。维护凭据只用于维护步骤，临时文件为 0600 并在结束时移除；完整数据备份和 journal 留在 serverA 的私有目录，Actions 仅保存不含正文的摘要证据。

仓库变量 SVRA_HOST_PUBLIC_KEY 保存通过可信 SSH 连接核对的 serverA ed25519 主机公钥。production Environment 限定 main，qlume runner 组需允许本仓库使用。运行参数仍由 [configs](../../configs/README.md) 管理。

部署运行凭据保存在 /opt/qs-ai/releases/<SHA>-<run>-<attempt>/runtime.json，目录 0700，文件 0600，支持容器重建与旧版本恢复。它们不进入镜像、Actions artifacts 或普通日志。部署 runner 的 SSH、Docker 和凭据临时目录在结束时删除。

生成、治理、评测、候选执行模式与模型目录写入分别使用 QS_AI_EXECUTION_ENABLED、QS_AI_GOVERNANCE_ENABLED、QS_AI_EVALUATION_ENABLED、QS_AI_CANDIDATE_MODE_ENABLED、QS_AI_MODEL_V2_WRITES_ENABLED，工作流默认 false。并发与供应商总容量另配置，已有 Run 模式不会随部署转换。精确变量与嵌套应用映射以[工作流](../../.github/workflows/deploy.yml)和[打包脚本](../../scripts/cd/deploy.py)为准。

QS_AI_QS_ADDRESS 提供 QS 授权/正文读取 endpoint。模型执行启用时，打包脚本要求 HTTPS 模型 endpoint 和 DeepSeek 凭据；QS_AI_MODEL_API_KEY 与 QS_AI_DEEPSEEK_API_KEY 同时配置须一致，智谱使用 QS_AI_ZHIPU_API_KEY。凭据不进入资产指纹。

QS_AI_MESSAGING_BINDING 是经审阅的非秘密 JSON。最终事务绑定包含binding_revision、enabled=true、provider=rocketmq、publish_enabled、rocketmq文件路径、transactions.ai.mysql、原JOSE文件路径和max_in_flight=1；身份/完整预算约束见[当前部署契约](../../docs/04-接口与运维/05-部署迁移与兼容回滚.md#m4aimysql-发布绑定c06进行中)。生产打包以及主机 prepare、apply、restore 只接受完整最终事务绑定；缺失、禁用、NSQ及无事务owner的M1绑定在镜像加载、迁移和服务替换前拒绝。历史材料保留供取证，不能作为普通部署或回退候选。打包脚本限定 `/run/qs-ai-jose/` 的角色/kid 文件，从 `/var/lib/fangcun-m4-materials/qs-ai-messaging/versions/<binding_revision>/` 单文件只读挂载，不自动创建缺失源文件。发布 manifest 固定绑定摘要，目标主机核对文件与运行身份。缺少绑定的历史发布不能满足当前常驻 server 的 MQ 要求。

## 迁移、验收和失败处理

普通部署在进入运行切换前先调用已有 `prepare` 阶段，核对归档、加载并固定镜像、完成离线配置与迁移 head 检查。活动数据库维护执行器因此可以读取目标镜像契约；准备失败时不进入运行切换。显式 `prepare` 仍只准备镜像，回退流程仍使用既有成功版本。

手动发布入口的 `operation=prepare` 必须给出已构建的 `candidate_digest`，复用已有离线客户端和主机阶段。它不构建镜像、不探测当前数据库、不停止或启动业务服务、不更新 state 指针；只上传 `qs-ai-prepared-*` 制品，不生成 `qs-ai-deployed-*` 标记。服务源码 `revision` 仍须是 main 祖先且该 SHA 的 push CI 成功，生产环境仍只允许从 main 执行工作流。

只转运使用手动 `operation=transfer`，同时填写完整服务源码 `revision` 和已构建的 `candidate_digest`。工作流将 Linux amd64 镜像归档送到 ServerA 的 `/opt/qs-ai/incoming-<SHA>-<run>-<attempt>/` 私有目录。接收端校验长度和 SHA-256 并持久化归档，Actions 仅保存 `qs-ai-transferred-*` 摘要。离线装载、运行配置和业务切换分别使用对应的获批入口。

数据库探针核对 MySQL 版本、当前与目标 Alembic heads；迁移后必须与镜像的全部 heads 完全相同。云实例须支持当前 MySQL 任务实现；CI 版本兼容性另行核验。普通部署在Alembic或停止旧服务前拒绝跨0038/0040及0039中间态；对应自动部署同样受阻。迁移单独执行，不与服务启动绑定；MySQL DDL 失败可能部分完成，须核对实际结构后处置。

迁移或迁移后 schema 检查失败时不切换服务。服务切换失败且 schema 未变化时恢复旧版本；schema 已变化时要求兼容性处理，不自动降级数据库。首次没有旧版本的服务启动失败会停止本次容器。

state.json 仅在脚本自动部署检查（readiness、准确镜像、mTLS和数据库）通过后更新，保存 current/previous 发布目录。每个发布目录有 manifest.json（提交、镜像 ID/digest、归档摘要）、verification.json（迁移版本与阶段）；失败时另有 failure.json（脱敏阶段）。成功后删除大体积镜像归档，Docker 镜像和受限运行配置保留用于恢复。旧版本清理目前由运维按保留策略进行，须保留 current/previous。

回滚可由 GitHub 手动工作流 operation=rollback 发起，也可以使用成功发布目录保留的 deploy.py rollback。回滚不调用模型，不修改业务数据，不执行 Alembic downgrade。目标镜像须识别当前持久契约，先比较current数据库与目标镜像离线head、通过自身exact-head结构探针及MQ密钥预检；已经 MQ-enabled 的发布不得回落 messaging-disabled。禁止删除消息表、mq_owned 或原回执来绕过归属限制。

## 运行范围

生产模板将 `HOME=/tmp` 与既有 64 MiB tmpfs 配套使用。RocketMQ Python 驱动导入时即创建 `$HOME/logs/rocketmq_python`；默认 `/home/app` 位于只读根文件系统，会在连接 Broker 前失败。prepare、apply 和兼容恢复的离线预检先实际导入驱动，再进入数据库检查和运行切换；只导入类，不构造客户端或启动业务循环。


接管检查通过容器内的 `id -u` 核验实际 UID 为 10001，并继续比较原生 Compose 与容器用户配置；Docker `User` 使用名称 `app` 是有效配置。失败只公开固定阶段码，原始 SSH／Docker／配置错误正文继续隐藏。

原生 profile 可以保持 root 私有权限。接管使用既有授权的 `sudo -n docker compose ... config` 读取当前固定 namespace 的配置，完整渲染摘要必须与实际容器的环境、镜像、挂载、身份和资源约束一致。部署账号无法直接读取的原文件哈希标记为 `null`、`native_files_raw_hashes_available=false`，不能当作原始字节哈希已核验；不增加文件可读权限或通用 root Python 权限。

普通发布与回退在镜像加载、数据库探测和停止服务前，核对实际运行镜像与 `state.json.current` 的绑定。若独立维护流程已更新运行版本而旧台账未同步，发布拒绝继续，不能把旧指针当作可用回退版本。

此时保持 `AUTO_DEPLOY_ENABLED=false`，使用 [Existing AI runtime handoff](../../.github/workflows/runtime-handoff.yml) 的三个独立操作。`inspect` 只读取得当前容器、镜像、源码、旧台账和原生 Compose 配置的哈希；`prepare` 输入这些精确值及新的 `<当前源码 SHA>-<run>-<attempt>` 检查点 ID，在主机私有目录保存当前配置和旧台账原始字节，复用材料、密钥、TLS、只读 exact-head schema 和当前 mTLS 探针；`adopt` 输入准备结果的 `prepared_sha256`，在两把既有发布锁下重查运行事实和材料后才更新指针。两步均不停止、重建或启动服务，不执行 Alembic、不修改业务数据。准备失败保留现场且不更新指针。 原生检查点可能冻结当前实例的静态 IPv4／IPv6 地址。其单次文件、schema 等预检容器使用私有临时 Compose 副本，仅取消静态地址，以免与仍在运行的实例争用地址；环境、卷、网络及资源预算保留。实际 up／stop／回退仍使用原始冻结配置，临时文件在命令结束或失败时删除。失败分类分别标记检查点文件、消息绑定、离线预检、schema 契约／只读探针和实时 mTLS，不能把后续兼容性失败记为运行配置漂移；输出仍只含允许的阶段与异常类型，不公开配置或驱动原文。

检查点固定实际镜像 ID，记录 `provenance=observed-existing-runtime` 和 `deployed=false`，不冒充一次新部署。旧 `state.json` 原始字节保存在检查点的 `old-state.json`，历史发布目录保留；不兼容的旧指针退出普通 `previous` 候选。下一次正常发布成功后，当前检查点才成为其回退版本。配置正文只保存在 serverA 的 0700/0600 路径，不进入 Actions 制品或日志。Compose 导出省略的 `create_host_path=false` 会显式写回检查点，保持单文件只读挂载限制。

可选 Secret `SVRA_SUDO_PASSWORD` 只通过 SSH 标准输入传给已固定哈希的 `--verify-installed` 材料验证命令；Docker 等其他命令仍使用既有 `sudo -n` 规则。密码不进入命令参数、容器环境或制品。无该 Secret 时继续使用原来的免密验证规则；认证失败须修正有效作用域的凭据，不修改 sudoers 或绕过材料检查。接管不代表后续新版本已完成生产验收。

一个 qs-ai 容器，上限 768 MiB / 0.75 CPU，UID 10001、只读根文件系统和有界日志。HTTP 映射 127.0.0.1:18080，gRPC 仅容器网络可达。qs-ai-grpc / qs-ai-api 为网络别名。短维护窗口内先停止旧准入并排空全部旧进程，再启动新服务；回滚也先停止新服务，不允许执行器重叠。停止宽限 210 秒，MQ 发布器保留至业务回执和失败移交完成。

操作语义与证据分层见 [部署迁移与兼容回滚](../../docs/04-接口与运维/05-部署迁移与兼容回滚.md)。历史发布记录从 [文档总入口](../../docs/README.md)进入，不能把历史健康/验收刷新为当前状态。

发布作业的工具代码固定到工作流自身的 `github.workflow_sha`；构建镜像仍检出通过 gate 的服务 revision，`DEPLOY_SHA` 和候选 digest 仍指向已验收镜像。复用旧服务镜像时可以使用已验收的新发布工具，发布摘要分别记录 Service source 和 Tooling source。
