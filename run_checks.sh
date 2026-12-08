#!/usr/bin/env bash
# 一键自检: 语法编译 + 单元测试 + 端到端场景演示
set -euo pipefail
cd "$(dirname "$0")"

echo "==> 1/3 语法编译检查"
python3 -m compileall -q migrasched run_demo.py tests

echo "==> 2/3 单元测试"
python3 -m unittest discover -s tests -v

echo "==> 3/3 端到端场景演示"
python3 run_demo.py | tee /tmp/migrasched-demo-last.log | grep -E "验证结果|FAIL" || true

if grep -q "验证结果: 19/19 项通过" /tmp/migrasched-demo-last.log; then
  echo "ALL CHECKS PASSED"
else
  echo "DEMO CHECKS FAILED —— 见 /tmp/migrasched-demo-last.log"
  exit 1
fi
