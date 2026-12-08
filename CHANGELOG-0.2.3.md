# orca-lite 0.2.3 变更清单（对照《v0.2.3 修复任务书》）

| ID | 结果 | 改动 |
|---|---|---|
| F01 | 完成 | 删掉 0.2.2 的 `-p` 猜测检查（它会把 claude 的默认配置拦下来）；不再内置默认 agent；校验字段类型和范围、拒绝用布尔值冒充整数、拒绝未知字段、空命令、多个 `{prompt}`、缺失的角色、无效或成环的 fallback；配置错误在创建 run 之前就退出；新增 `orca-lite check`，对每个 agent 做一次真实的最小调用 |
| F02 | 完成 | 规划、总审、合并验证、最终验证都改为后台阶段任务，主循环每秒心跳一次；持久化阶段名、起始时间、期限和实例 ID；`stale_after` 默认 120 秒 |
| F03 | 完成 | 巡逻加项目级互斥锁；在 SQLite 事务里完成恢复声明：重读状态、扣预算、登记唯一 claim、设置有效期；新进程必须拿着当前未过期的 claim 才能接管；手动 resume 会作废旧 claim；心跳按实例 fence，旧实例会被 Superseded 拦下；杀进程前核对 pid 和启动时间 |
| F04 | 完成 | 故障分 10 类（额度/认证、权限、网络、超时、启动失败、非零退出、结构化输出错误、无改动、只读违规、资源）；规划和总审也走 fallback 链；每个阶段的重试预算持久化，重启不重置；未知错误一律归为 nonzero，不会猜成额度不足 |
| F05 | 完成 | 进程由子进程在 exec 前自己写 pidfile，堵住“刚 fork 就崩溃”的空窗；先 TERM，有限等待后再 KILL；AI、setup、verify、通知命令全部登记；全是僵尸的进程组判为已死；SIGTERM（可恢复）、stop 和 Ctrl-C（不自动复活）语义分开 |
| F06 | 完成 | 每次启动前，在整台机器共享的锁内检查“可用内存 ≥ 保留量 + 预计占用”，并且两次启动之间有间隔；不再强行启动；不足时记 WAIT_RESOURCE（不扣重试次数），超过 `resource_wait_max` 判 BLOCKED；默认并发改为 1 |
| F07 | 完成 | 只读任务在调用前后比对 HEAD 和全部改动，有任何变化就判违规；只读任务不提交也不合并；任何 AI 私自移动集成分支引用，都会在下一次合并或进入 scratch 时被回滚 |
| F08 | 完成 | 进入终态和写入通知发件箱在同一个事务里完成；通知 ID 固定为 `<run>-<状态>-<序号>`（`{notify_id}` / `ORCA_NOTIFY_ID`）；失败后指数退避，上限 1 小时、最多 `notify_attempts` 次；未配置时标为 unconfigured，不算已发送；报告原子写入 |
| F09 | 部分完成 | 本地测试全部通过；T15 被阻塞（见下） |
| 不变量4 | 完成 | 交付的那个 commit 本身必须通过 verify（`verified_sha == tip`）；`verify = "none"` 时结果标 UNTESTED |
| 第4节 | 完成 | 新增 events 表（run、任务、派发、阶段、agent、尝试次数、原因）；每次派发的原始输出单独存日志，有大小上限并做脱敏；`status` 显示阶段、心跳、资源等待、通知状态和最近事件 |

## 数据库升级与回滚
- 升级：启动时自动用 `ALTER TABLE ADD COLUMN` 补齐缺失的列，并新建 events 和 notifications 表，不清空任何数据。升级前请备份 `.orca-lite/state.db` 和 `orca-lite/*` 分支：`cp .orca-lite/state.db state.db.bak && git branch -l 'orca-lite/*'`。
- 回滚：0.2.2 会忽略多出来的列，把备份的 state.db 放回去即可。从 0.2.2 回到 0.2.3 时，已在运行中的 run 需要手动 `resume` 一次，因为旧记录里没有实例 ID。

## 验收矩阵
| 编号 | 结果 | 证据 |
|---|---|---|
| T01 | PASS | test_recovery：16 种非法配置逐字段拒绝；示例配置通过；配置错误时不留下悬挂的 run |
| T02 | PASS | test_main_loop_keeps_beating_during_a_long_phase；sim S11（`stale_after` 设为 2 秒，规划耗时 6 秒，没有被误杀） |
| T03 | PASS | test_hung_coordinator_killed_only_when_stale；watchdog 属性测试；sim S8（SIGSTOP） |
| T04 | PASS | 调度器属性测试（任意时刻崩溃，包括合并后、写库前）；sim S5、S5b、S7 |
| T05 | PASS | test_two_watchdogs_never_run_together；test_claim_handoff_and_manual_resume_race；sim S12（3 个巡逻同时跑，只恢复 1 次） |
| T06 | PASS | test_watchdog_claims…（声明到期后重新声明、预算不重置）；sim S9 |
| T07 | PASS | test_planner_falls_back_to_second_ai；属性测试；sim S15（三个角色都由备用 AI 接管）、S16（全部 AI 不可用时明确失败） |
| T08 | PASS | 属性测试（内存不足时从不启动）；sim S6、S6b。多 run 共用同一把机器级锁 |
| T09 | PASS | test_readonly_task_cannot_change_anything（4 种情况）；test_worker_moving_integration_ref_is_rolled_back；sim S13 |
| T10 | PASS | 属性测试的失败归因断言；sim S3、S4 |
| T11 | PASS | 3 条通知测试（退避、幂等 ID、预算用尽、未配置） |
| T12 | PASS | 属性测试（迟到、重复、恢复期间到达的结果全部被 fence 拒绝） |
| T13 | PASS | test_stop…；watchdog 属性测试；sim S14 |
| T14 | PASS | pytest 56 个全过；Hypothesis stress 档通过；11 处修复的变异检验全部被抓到 |
| T15 | BLOCKED | 本环境的 claude CLI 没有登录，也没有 agy。需要在伦敦按下面步骤跑 10 个真实项目 |

## T15 真实验收（在伦敦）
1. `orca-lite check` 两个 agent 都 OK
2. `python3 sim/sim.py` 全过
3. cron：`*/3 * * * * cd <项目> && orca-lite watchdog >> .orca-lite/watchdog.log 2>&1`
4. 每个项目一个空仓库，执行 `orca-lite run "<目标>"`，全程不碰；结束后保存 `orca-lite status <id>`、`.orca-lite/<id>/report.md` 和 `.orca-lite/<id>/logs/`
5. 正常运行和故障注入分开统计（故障注入：`kill -9` 调度器、`kill -STOP`、断网、暂时改坏 agy 命令）
