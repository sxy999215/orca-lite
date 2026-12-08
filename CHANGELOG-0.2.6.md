# orca-lite 0.2.6 稳定性修复（S01–S05）

只修稳定性，不加功能，不改架构。基线为 0.2.5，备份未改动。

## 证据（evidence/ 目录）
| 文件 | 内容 |
|---|---|
| s026-before-on-0.2.5.txt | 新写的 8 个测试，在未改动的 0.2.5 上运行：**8 failed** |
| s026-after-on-0.2.6.txt | 同一组测试在 0.2.6 上全部通过（含后来补的 2 个隔离测试，共 10 passed） |
| full-suite-0.2.6.txt | 全量 **131 passed**（原有 120 个，不删不改；新增 11 个，含 T02） |
| t02-before-on-0.2.6.txt / t02-after.txt | T02 修复前失败、修复后通过 |
| mutations-0.2.6.txt | 按 S05 新规则判定的全量变异检验。第一次全量结果为 53/57：3 项漏网（R04b、N02、S02，都是新旧防线互相掩护），1 项过期（N07 的匹配原文）。补上隔离测试并修正后，这 4 项单独重跑全部被抓到 |
| sim-0.2.6.txt | 黑盒模拟器 **62/62**，退出码 0 |

## 逐项
| 编号 | 0.2.5 中的缺陷 | 修复 | 测试 / 变异 |
|---|---|---|---|
| S01 | resume 继承了已死实例的阶段期限，新调度器第一次 tick 就被判超时 | resume 收尾时一并清空 `phase_deadline` | test_s01 / S01 |
| S02 | dispatch 只看 tick 开始时的状态快照，run 已进入终态后仍可能派发任务 | dispatch 开头重新读取真实状态；settle 之后如果已是终态，tick 立即结束 | test_s02 / S02 |
| T02 | （复审发现）在资源准入的过程中，run 可能被并发地改成终态，派发时仍用的是旧状态 | `start_dispatch()` 在自己的 SQLite 事务内部检查 run 是否仍处于 running，不是就拒绝派发并归还资源预留。上一版 CHANGELOG 说“每次派发前都会重新检查”，与当时的代码不符，已更正 | test_t02 / T02 |
| S03 | 任务超时只杀了 agent，worker 线程之后仍会提交代码、启动 verify | 期限到达时给 job 打上 cancelled 标记；worker 在 setup 后、agent 结束后、verify 前都会检查标记，命中就停止，不提交、不再启动新进程；被取消的合并跳过 verify 和发布 | test_s03（2 项）/ S03a、S03b |
| S04 | N07 把所有输出都截成最后 1MB，git 输出和规划 JSON 也会被悄悄截断 | 区分两种捕获方式：日志和闲聊只保留尾部并加注说明；结构化数据（全部 git 输出、规划/总审的 JSON）完整读取，超过 64MB 就杀掉进程并明确报错 | test_s04（2 项）/ S04a、S04b |
| S05 | 变异脚本把 pytest 的任何非零退出都算作“抓到” | 先确认未变异的测试本身能通过，否则标 BASELINE-FAIL；变异后编译不通过标 INVALID；收集失败、导入错误等标 INVALID；超时标 TIMEOUT；只有“有测试断言失败”才算 CAUGHT；汇总行列出各类数量 | test_s05（2 项） |

## 其他
- 示例配置中的 `python -m pytest` 改为 `python3 -m pytest`，只装了 python3 的机器上原写法会返回 127。
- R03b 的单独单测已在 0.2.5 中补上；变异清单的数量以脚本输出的汇总行为准。

## 已知限制（不阻塞交付，按原则记录）
- 模拟器受机器负载影响：S17 的准入判断依赖 MemAvailable，机器负载高时这个值波动大。请在机器空闲时单独运行。
- 没有沙箱：失控的 AI 仍可改写 state.db 和 .git。目前只做了一道防护：巡逻程序拒绝执行被篡改过的配置。真正的隔离需要给 agent 单独开系统用户或容器。
- 代码量还在增长：增量全部来自稳定性修复。精简放到真实运行验收之后。

## T15：伦敦 10 个真实项目，状态 BLOCKED
本环境没有可用的 claude 和 agy，不能用模拟代替。请在伦敦按以下步骤验收：
1. `orca-lite check`
2. `python3 sim/sim.py`（机器空闲时运行）
3. 在 cron 中安装 watchdog
4. 连续运行 10 个不同的真实项目，期间不做任何人工干预
5. 每个项目保存 `orca-lite status <id>`、`report.md` 和 `logs/`

## 修订 2（审查 T01 + 0.2.6 Codex 实跑失败）
| 编号 | 问题 | 修复 | 证据 |
|---|---|---|---|
| T01 | “未取消”检查和启动进程是两步，取消如果恰好落在中间，旧任务照样会启动 AI、setup 或 verify | 每个 job 和每次阶段尝试都带一个取消令牌。`sh()` 在令牌锁内完成“检查标记、启动进程、登记进程组”；`cancel()` 在同一把锁里置位，然后杀掉全部已登记的进程组，并等它们确实退出。规划、任务执行、合并验证、最终验证都使用这一机制；进程确认退出之后才归还资源额度 | t01-before-on-0.2.6.txt：6 failed；t01-after.txt：6 passed；变异 T01a–c 全部抓到 |
| CDX | Codex 会回显整段对话（提示词里的示例 JSON、回答、再重复一遍回答），旧解析器取“第一个 { 到最后一个 }”，拼出的是坏 JSON，规划 3 次全部失败 | 逐个找出输出中所有完整的 JSON 对象，从后往前试，取第一个通过格式校验的。如果输出回显了提示词，与提示词示例完全相同的对象必须比回显多出现一次，才算真正作答，避免把纯回显误判成计划或“done” | codex-echo-before.txt（收集阶段即失败）、codex-echo-after.txt；变异 CDX1–2 全部抓到 |
| CDX3 | `check` 只匹配 ORCA_OK 字样，解析格式坏了也能通过 | `check` 要求 agent 回一个 JSON，并用规划用的同一套解析器读取 | test_check_requires_parseable_json；变异 CDX3 |

全量测试 **145 passed**（原有 131 个不删不改，新增 14 个）。

内存提示：默认 `min_free_mb = 1024` 加上 `agent_mem_mb = 1024`，意味着可用内存要有约 2GB 才会放行。小内存机器请按实测调低这两项，否则会一直处于 WAIT_RESOURCE，最后判为 BLOCKED。

## 修订 3（0.2.6 修订 2 + Codex 实跑计算器，第二次失败）
| 问题 | 修复 | 证据 |
|---|---|---|
| AI 自己跑测试生成的 `__pycache__` 被一起提交；合并验证重新生成 .pyc 后，被判为“verify 修改了被跟踪文件”，合并被拒 | 提交时永远排除缓存目录（`__pycache__`、`.pytest_cache` 等）；验证后检查改动时也忽略缓存目录。仓库没有 .gitignore 也不受影响 | calc-run-before.txt（3 failed）/ calc-run-after.txt（3 passed）；变异 RUN2a |
| 规划 AI 不知道校验命令，测试任务和实现任务被并行安排 | 规划提示词追加：校验命令；“用到或测试别的任务代码的任务，必须把该任务写进 deps” | RUN2b |
| worker 不知道校验命令 | worker 提示词追加：校验命令，并要求结束前先跑一遍 | RUN2c |
| 空项目上 `unittest discover -s tests` 在 tests 目录出现前就报错 | 属于配置问题，不改代码。示例配置给出写法：`[ ! -d tests ] \|\| python3 -m unittest discover -s tests -v` | — |

全量测试 **148 passed**。

## 修订 4（审计 5 项）
| # | 问题 | 修复 | 证据 |
|---|---|---|---|
| 1 | 巡逻用 killpg 杀协调器；协调器如果不是进程组长（nohup、cron、systemd 启动），失败会被静默吞掉，run 永远卡住 | 新增 `kill_pid` 只杀这一个进程（发 TERM，有限等待后发 KILL），它的子进程由 pidfile 和标记机制另行清理 | test_a1 / A1 |
| 2 | resume 被拒绝前已经改写了 config_sha，绕过了防篡改检查 | 只有接管成功后才写 config_sha；被拒绝时不改动 run 的任何字段 | test_a2 / A2 |
| 3 | stop 依赖配置文件，配置被改坏后人无法止损 | stop 在读取配置之前执行 | test_a3 |
| 4 | 任务超时后，主线程马上删掉工作树，而 worker 线程可能还在里面；worker 的 git 命令也不受取消令牌约束 | 超时任务的工作树等迟到的结果到达后再清理；commit 用到的所有 git 命令都接入取消令牌 | test_a4（2 项）/ A4、A4b |
| 5 | 回显判断依赖提示词原文：CLI 回显时只要改了排版，就会把示例 `{"done": true}` 当成总审通过；输出超过 4MB 时，判断和解析用的不是同一个窗口 | 改为“提示词里的示例 JSON 全部出现在输出中”才算回显，比较的是解析后的 JSON，不受换行、缩进、前缀影响，且与解析使用同一窗口。没有采用补丁里的子串方案，因为它对改了排版的回显无效 | test_a5（2 项）/ A5 |

修复前在修订 3 上失败、修复后通过：audit5-before-on-0.2.6r3.txt / audit5-after.txt。
全量测试 **155 passed**。

## 修订 5（变异覆盖复核）
复核指出的 6 点全部成立，已逐条处理：

| # | 问题 | 处理 |
|---|---|---|
| 1 | S02 被 T02 掩护后漏网 | 新增 tests/test_iso026.py，单独验证 S02：run 已经结束时，dispatch 连资源申请和 start_dispatch 都不会走到。复核中又发现 S03a 被 T01 的令牌掩护，同样补了隔离测试：被取消的任务必须报告为 timeout 并注明 cancelled，不能报成含义不明的 rc=125 |
| 2 | 6 条变异的匹配原文过期（F02、R01a、R01c、R02、S03b、S04b），后来 S04a 也过期了 | 全部按当前源码更新 |
| 3 | mutations-0.2.6-final.txt 是截断的 | 已删除，换成 **mutations-0.2.6-full.txt**：完整的 72 项，带汇总行，**72/72 抓到，0 漏网、0 过期、0 无效** |
| 4 | codex-echo-after.txt 是用 -k 筛选后跑的 | 已按整个文件重新生成：8 passed |
| 5 | CDX1 第一次漏网 | 属实。原因是第一版变异调用的是已修好的解析器，没有真正把 bug 放回去。改成忠实还原 0.2.6 的“首个 { 到末个 }”做法后，抓到 |
| 6 | 模拟器怕负载；代码量增长 | 两条都属实，记入已知限制。核心代码现在 2306 行，比 0.2.4 增长约 10%，增量全部来自稳定性修复，没有新功能 |

变异脚本新增 `-j N` 参数，可以多路并行（每个变异在独立的临时副本里运行）。6 路跑完整套用时约 3 分 40 秒，串行需要 10 分钟以上。

注意：机器只有 2 个 CPU。所有基线测试都是在同样的负载下先跑通的，而且只有真实的断言失败才计为“抓到”，所以负载不会造成虚假的抓到。

全量测试 **157 passed**。


## rev6 — 状态目录移出项目

- 新增 `state_root(repo)`：state.db、watchdog 锁、run 目录（worktree/日志/报告/pid）全部默认放到
  `~/.local/state/orca-lite/<名>-<sha1(realpath)[:12]>/`，项目里不再出现 `.orca-lite/`，也不再改 `.git/info/exclude`。
- 位置首次使用即钉在 `.git/orca-lite-state`：cron 与终端环境不同、或项目里后来又出现 `.orca-lite/` 时，不会把状态分裂成两份。
  （实现过程中本仓库测试 test_r024 正好撞出这个分裂：同一 run 的 worktree 一半在旧位置一半在新位置 → git worktree 冲突；已修并加回归。）
- 兼容：已有 `<repo>/.orca-lite/state.db` 的老项目继续用原位置，不迁移。
- 测试：tests/conftest.py 给每个测试独立 ORCA_LITE_HOME（不污染真实家目录）；新增 tests/test_state_home.py 6 项
  （新项目零写入、项目里 git clean -fdx + rm -rf 后 run 完好、同名项目不冲突、老项目兼容、钉住后换环境不分裂、端到端 run 后项目仅剩配置文件）。
- 变异：SH1（状态放回项目内）、SH2（同名项目共用目录）、SH3（不钉住）全部被抓。
- 证据：evidence/state-home-before-on-rev5.txt（rev5 上报错）、state-home-after.txt（6 passed）、
  full-suite-0.2.6.txt（163 passed）、mutations-0.2.6-full.txt（75/75）、sim-0.2.6.txt（62/62）。
- 作用边界：防人/构建工具/AI 误清理项目目录；不防恶意 AI 主动去家目录删文件（未加沙箱，按用户要求）。


## rev7 — rev6 复审的 3 条（均先复现、后修复）

1. 钉住文件在 worktree/submodule 里写不进（`.git` 是文件）→ 改用 `git rev-parse --absolute-git-dir`；临时文件名加线程 id。
2. `reap_orphans` 遇到存活 run 时没关锁 fd → 补 `lock.close()`。
3. 回显被 TUI 折行/加前缀后，长示例 JSON 解析不出，防回显失效 → 增加"提示词首行（只比字母数字）出现在输出里"也判为回显。
   不用原样字符串锚点：提示词按 20–28 列折行时会把锚点切断。不用 nonce：回显里的示例同样带着它，区分不了回显与作答，且要改提示词格式（0.2.x 不加功能）。
- 回归：tests/test_rev6_review.py 4 项（修复前 3 失败，evidence/rev6-review-before.txt）；变异 RV1/RV2/RV3 全抓到。
- A5 变异因该行被改而 STALE，已改成对新行的忠实还原，仍被抓到。
- 全量：167 passed；变异 78/78；模拟 62/62。

### rev7 补充 — 扩展快速模拟（sim/quick_sim.py，三组 20 个场景，88 项检查）

- 新发现并修复：协调进程已死时执行 `orca-lite stop`，只改状态不杀孤儿 agent（要等下一次 cron watchdog，没配 cron 就一直跑）。
  修复：stop 之后调用 `reap_orphans`（只动锁空闲的 run，活着的协调进程的 agent 不碰）。
  回归 tests/test_stop_orphans.py 2 项（修复前 1 失败：evidence/stop-orphans-before.txt）；变异 STP1 被抓到。
- 记录未修（低危，rev5 起就有）：在非 git 目录里 `orca-lite run` 会抛 traceback（"not a git repository"），并留下一条
  planning 状态的 run；之后 watchdog 会对它空转 5 次 resume 才判失败并发失败通知。
- 模拟工具：sim_agent 加 SIM_REVIEW_SLOW；setup() 加 repo_name；sim.py 加 owner_alive()。
- 全量：169 passed；变异 79/79；sim 62/62；快速模拟 88/88（evidence/quick-sim-rev7-g{1,2,3}.txt）。
