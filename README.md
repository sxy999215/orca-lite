# orca-lite

从 [stablyai/orca](https://github.com/stablyai/orca) 提炼出的轻量 AI 指挥调度系统。下达一条命令后，系统会自动指挥多个 AI 干活，直到任务完成或明确失败，中途不需要人工操作。

```
orca-lite run "给这个项目加上用户登录，含单元测试"
```

## 流程

1. **规划**：planner AI 把目标拆成任务 DAG（JSON 格式，会校验 id 唯一、依赖存在、无环，输出不合格就自动重问）
2. **派发**：依赖都完成的任务，最多 N 个并行。每个任务跑在独立的 git worktree 里，基于集成分支的最新状态
3. **执行**：以非交互子进程的方式调用 AI（`claude -p` / `codex exec` / `gemini -p`），超时会整组进程一起杀掉
4. **验收**：AI 退出码非 0、没改任何文件、或 `verify` 没通过，都算失败，失败原因会附在下一次重试的提示词里
5. **合并**：合进集成分支 `orca-lite/<run>` 后重新跑一次 `verify`，不通过就回滚，保证集成分支始终是绿的
6. **总审**：全部完成后由 reviewer AI 检查是否达成目标，没达成就追加修复任务，回到第 2 步。每次全部完成都要过总审，**只有总审明确说 done 才算完成**；总审 AI 掉线、输出无效，或修复轮数用完仍不合格，一律判失败
7. **收尾**：生成 `report.md`，并执行 `on_finish` 通知（例如发 GitHub Issue）

## 无人值守（3 分钟巡逻）

巡逻是独立进程，由 cron 拉起，不依赖调度器存活：

```
*/3 * * * * cd /path/to/project && orca-lite watchdog >> ~/.local/state/orca-lite/watchdog.log 2>&1
```

每次巡逻做这几件事：
- 对每个 run 抢一下 flock 锁：抢得到，说明调度器已经死了，就在后台执行 `resume`
- 抢不到锁、但心跳停止超过 `stale_after` 秒的，判定为假死：按登记的 pid 和启动时间核对后杀掉，再 resume
- 每次拉起之前先计数，超过 `max_resumes` 次判失败并通知。启动阶段就崩溃的 resume 同样会被计入，不会无限重启
- 已结束但通知没发成功的 run，重发通知
- 清理死掉的 run 留下的孤儿 agent，存活 run 的 agent 不碰

Ctrl-C 会把 run 标记为 stopped，巡逻不会自动拉起，要继续就手动 `resume`。

## 失败尝试的成果会保留（0.3.0）

任务的某次尝试失败（agent 报错/超时、验证不过、结果过期）时，删工作树之前先把里面的全部内容（已提交 + 未提交，
不含 .gitignore 忽略的文件）存成 git 引用 `refs/orca-lite/failed/<run>/<任务>-<派发id>`，提交说明里写着失败原因。
没有任何改动的尝试不存；成功合并的不存。这些引用不是分支，`git branch` 里看不到，`git clean` 删不到。
报告（report.md）末尾会列出来。

    git for-each-ref refs/orca-lite/failed/          # 列出全部
    git log -p refs/orca-lite/failed/<run>/<…>       # 看内容和失败原因
    git checkout -b rescue refs/orca-lite/failed/<run>/<…>   # 取回
    git for-each-ref --format='delete %(refname)' refs/orca-lite/failed/ | git update-ref --stdin   # 全部清掉

## 从 Orca 保留的机制

- 严格状态机：`pending → ready → running → completed / failed`，非法迁移直接拒绝
- dispatch_id 做 fence：只有当前这次派发能结算任务，过期或重复的结果会被丢弃，绝不会合并进去
- 熔断：同一任务失败 3 次就判失败，依它的下游任务级联失败
- 崩溃恢复：以 git 为准。合并时先 verify 再提交，提交信息里带 `orca-lite-dispatch: <id>`；恢复时有这行的派发直接记为完成，没有的作废重派，不占用重试次数。规划阶段崩溃会重新规划，不会出现空任务算成功
- 单实例：每个 run 一把 flock，重复启动会被拒绝
- 不留孤儿进程：Ctrl-C 时杀掉所有 agent 进程组；即使是 kill -9 崩溃，resume 时也会按 pidfile（pid + 启动时间，防 pid 复用误杀）清理残留 agent

## 依赖（setup）

新 worktree 里只有 git 跟踪的文件，没有 node_modules、venv、.env 等。配置 `setup` 命令后，每个任务的 worktree 和集成 worktree 都会先执行它。setup 产生的路径不会被提交，合并后的清理也会跳过它们。

## 命令

```
orca-lite run "<目标>"        # 开跑
orca-lite resume <run_id>    # 崩溃或 Ctrl-C 后继续
orca-lite status [run_id]    # 查看进度
```

配置写在项目根目录的 `orca-lite.toml`，参考 `orca-lite.example.toml`；不内置默认 agent，改完先跑 `orca-lite check`。新命令：`orca-lite stop <run>`（人工停止，巡逻不会复活）。0.2.3 的全部变更、数据库升级说明和验收矩阵见 CHANGELOG-0.2.3.md。

状态目录（state.db、锁、worktree、日志、报告）默认放在**项目外**：`~/.local/state/orca-lite/<项目名>-<路径哈希>/`，
项目里 `git clean -fdx` / `rm -rf` 删不到正在跑的任务。首次使用时位置会钉在 `.git/orca-lite-state`，之后 CLI、cron
watchdog、恢复进程无论环境变量怎样都找同一处。`ORCA_LITE_HOME` 可改基目录（仅对尚未钉住的项目生效）。
老项目若已有 `<项目>/.orca-lite/state.db`，继续用原位置，不自动迁移。查位置：`cat .git/orca-lite-state`。

## 测试

`pytest tests/`（属性测试默认每项 300 组；`HYPOTHESIS_PROFILE=stress pytest tests/` 每项 4000 组）

- `test_props.py`（hypothesis 属性测试）：随机 DAG、随机失败、合并冲突、重复或迟到的结果、任意时刻崩溃后恢复，每一步都检查以下不变量：
  并发数不超上限；依赖没完成的任务不会开跑；终态不再改变；重试不超过次数；过期的结果不会被合并；每个完成的任务恰好合并一次；依赖失败的任务必定失败；运行一定会收敛
- `test_recovery.py`：真实 git 下测合并后崩溃的对账、合并中途崩溃后的清理、verify 失败不进分支、总审改不动集成分支、单实例锁、巡逻（只拉起死掉的 run、重发通知、放弃反复崩溃的 run）、清孤儿时不误杀存活 run 的 agent
- `test_watchdog_props.py`：随机生成的 cron 时间线，每次被拉起的调度器随机表现为启动即崩、正常心跳、假死或完成。断言：不会同时存在两个调度器；不会误杀正常心跳的调度器；重启预算在拉起前扣除；最终一定结束且只通知一次
- `test_e2e.py`：真实 git 加假 AI，跑通规划、并行、verify 失败重试、合并、总审追加任务、通知的全流程
