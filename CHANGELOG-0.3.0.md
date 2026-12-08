# orca-lite 0.3.0

## 新功能：失败尝试的成果会保留

起因：伦敦第三趟真实运行失败，agent 已写好的抽文本器（XObject 跳过不抛错）随失败的工作树被删除，没有留下。

- 任务的某次尝试失败（agent 报错/超时、验证不过、结果过期被丢弃）时，删除工作树之前，把其中全部内容
  （已提交 + 未提交，不含被 .gitignore 忽略的文件）存为 `refs/orca-lite/failed/<run>/<任务>-<派发id>`，
  提交说明写明任务、agent、派发 id 和失败原因。
- 用临时 index 拍快照，不碰 agent 的工作树和用户的检出；不需要 git 锁。
- 不存：没有任何改动的尝试；已成功合并的尝试。快照出错不影响清理（只是不存）。
- 报告 report.md 末尾列出本 run 保存的全部引用及取回命令。
- 代码：runtime.Git.salvage（约 30 行）、cleanup(job, salvage=原因)、prepare 记录 job.base；
  coordinator 在失败和过期结果两处传原因；cli.report 列出引用。

## 测试与证据

- tests/test_salvage.py 5 项：未提交成果保留（伦敦场景）、已提交被拒成果保留、无改动/成功不存、
  忽略文件不进快照且不碰任何检出、端到端（flaky 第一次被验证拒绝，恰好留下那一次，报告里列出）。
  0.2.6 上 5 项全失败（evidence/salvage-before-on-0.2.6.txt），0.3.0 全过（evidence/salvage-after.txt）。
- 性质测试 test_props 新增不变量：每次尝试第一次被清理时，"存快照" 当且仅当 "未被合并"
  （随机失败、冲突、重复/迟到结果、崩溃恢复下都成立）。
- 变异 SV1–SV7（含 SV1e）共 8 个全部被抓到。
- 快速模拟新增 1g：每次尝试都写好代码后失败 → run 失败，每次尝试各留一个引用、内容可读、报告列出、
  不出现在 git branch、可 git checkout -b 取回。
- 0.2.6 的测试一项未删未弱化；4 个测试里的假工作区 cleanup 签名补了 salvage=None 参数。
