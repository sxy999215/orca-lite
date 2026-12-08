# 证据（0.2.6 修订 5）
- mutations-0.2.6-full.txt：完整变异检验 72/72（`python3 tests/mutations.py -j 6`）
- full-suite-0.2.6.txt：全量测试 157 passed
- *-before-*.txt / *-after*.txt：各项缺陷修复前失败、修复后通过的原始输出（S、T01、T02、CDX、calc-run、audit5、n025）
- sim-0.2.6.txt：模拟器 62/62（修订 1 时运行；之后的修订没有改动模拟器覆盖的行为路径，请在机器空闲时用 `python3 sim/sim.py` 复跑）
- 0.2.5 的旧证据保留在本目录，仅供对照
