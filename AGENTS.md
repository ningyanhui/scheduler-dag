# AGENTS.md

## Cursor Cloud specific instructions

Scheduler DAG 是一个纯 Python 的工作流（DAG）调度 CLI 工具。环境为系统 Python 3.12（无 conda）。

### 依赖与安装
- 标准安装见 `README.md` / `setup.py`：`pip install -e .`（会安装到用户 site-packages，依赖 `graphviz`、`requests`）。该步骤已包含在 Cloud 启动更新脚本中。

### 运行测试
- 测试是 `unittest`（非 pytest）：`python3 -m unittest discover -s tests -p "test_*.py"`。
- 已知非环境问题：`tests/test_basic.py::TestShellTask` 的两个用例单独运行都通过，但同一类一起运行时会有 1 个偶发失败（exit code `None`）。根因是 `scheduler/task.py::stream_output` 读取 `process.returncode` 前未调用 `process.wait()` 的竞态，属于既有代码问题，与环境无关，勿当作环境故障处理。

### 运行应用（hello-world）
- `python3 scheduler_cli.py info --config ./config/test_workflow.json`
- `python3 scheduler_cli.py run --config ./config/test_workflow.json`

### 重要 gotcha
- `PythonTask` / `PySparkTask` / SparkSQL 等通过 `python`（而非 `python3`）调用子进程。本机已安装系统包 `python-is-python3` 提供 `python` 命令；若缺失会报 `No such file or directory: 'python'`。
- `visualize` 子命令需要系统级 graphviz 二进制（`dot`）：`sudo apt-get install -y graphviz`（Python `graphviz` 包仅是绑定，不含 `dot`）。
