#!/usr/bin/env python
# -*- coding: utf-8 -*-
# @Time    : 2025/4/29 09:35
# @Author  : ningyanhui
# @File    : test_python_task.py
# @Project : scheduler_dag
# @Software: PyCharm
# @Description:
"""
功能描述：

输入：

输出：

使用方法：

依赖项：

注意事项：

版本历史：
- v1.0 (2025/4/29): 初始版本
"""
import argparse

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="test python task")
    parser.add_argument("--task_name", help="配置文件路径")
    parser.add_argument("--day_id", help="源表名")

    args = parser.parse_args()

    print(f"测试python脚本任务: {args.task_name},日期为: {args.day_id}")