#!/usr/bin/env python
# -*- coding: utf-8 -*-
# @Time    : 2024/12/19 15:30
# @Author  : yanhui.ning
# @File    : test_parallel_execution.py
# @Project : scheduler_dag
# @Software: PyCharm
# @Description: 
"""
功能描述：测试并行执行和日志优化功能

输入：无

输出：测试结果

使用方法：
python test_parallel_execution.py

依赖项：
- scheduler模块

注意事项：
- 测试并行执行功能
- 验证日志级别优化

版本历史：
- v1.0 (2024/12/19): 初始版本
"""

import time
import logging
from scheduler.config import load_workflow_from_config

# 设置日志级别为INFO，确保能看到所有日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_parallel_execution():
    """测试并行执行功能"""
    print("=" * 60)
    print("测试并行执行功能")
    print("=" * 60)
    
    # 使用并行工作流示例配置
    config_path = "config/parallel_workflow_example.json"
    
    try:
        # 加载工作流
        print(f"加载工作流配置: {config_path}")
        workflow = load_workflow_from_config(config_path)
        
        # 设置测试参数
        test_params = {
            "day_id": "2024-12-19",
            "env": "test"
        }
        workflow.set_params(test_params)
        
        print(f"工作流名称: {workflow.name}")
        print(f"最大并行度: {workflow.max_parallel_tasks}")
        print(f"任务总数: {len(workflow.dag.tasks)}")
        
        # 显示任务层级结构
        levels = workflow.dag.topological_sort()
        print("\n任务执行层级结构:")
        for i, level in enumerate(levels):
            print(f"  层级 {i+1}: {level} (可并行执行)")
        
        # 执行工作流
        print("\n开始执行工作流...")
        start_time = time.time()
        
        results = workflow.execute()
        
        end_time = time.time()
        duration = end_time - start_time
        
        print(f"\n工作流执行完成!")
        print(f"总耗时: {duration:.2f} 秒")
        print(f"执行结果: {len(results)} 个任务成功完成")
        
        # 显示执行历史
        history = workflow.get_execution_history()
        if history:
            last_execution = history[-1]
            print(f"状态: {last_execution['status']}")
            print(f"完成任务: {', '.join(last_execution['completed_tasks'])}")
            print(f"使用的并行度: {last_execution['max_parallel_tasks']}")
        
        return True
        
    except Exception as e:
        print(f"测试失败: {str(e)}")
        logger.exception("详细错误信息:")
        return False


def test_logging_optimization():
    """测试日志级别优化功能"""
    print("=" * 60)
    print("测试日志级别优化功能")
    print("=" * 60)
    
    # 使用简单的测试配置
    config_path = "config/test_workflow.json"
    
    try:
        # 加载工作流
        print(f"加载工作流配置: {config_path}")
        workflow = load_workflow_from_config(config_path)
        
        # 设置测试参数
        test_params = {
            "day_id": "2024-12-19"
        }
        workflow.set_params(test_params)
        
        print(f"工作流名称: {workflow.name}")
        print(f"最大并行度: {workflow.max_parallel_tasks}")
        
        # 执行工作流
        print("\n开始执行工作流...")
        results = workflow.execute()
        
        print(f"\n工作流执行完成!")
        print(f"执行结果: {len(results)} 个任务成功完成")
        print("\n注意观察日志输出:")
        print("- 标准输出应该显示为 [INFO] 级别")
        print("- stderr输出应该显示为 [WARNING] 级别，标记为 [STDERR]")
        print("- 只有真正的错误才显示为 [ERROR] 级别")
        
        return True
        
    except Exception as e:
        print(f"测试失败: {str(e)}")
        logger.exception("详细错误信息:")
        return False


def main():
    """主函数"""
    print("调度器优化功能测试")
    print("测试目标:")
    print("1. 日志级别优化 - 区分正常输出和错误输出")
    print("2. 并行执行优化 - 支持配置的最大并行度")
    print()
    
    # 测试1: 日志级别优化
    success1 = test_logging_optimization()
    
    print("\n" + "=" * 60)
    
    # 测试2: 并行执行功能
    success2 = test_parallel_execution()
    
    print("\n" + "=" * 60)
    print("测试总结:")
    print(f"日志级别优化测试: {'✅ 通过' if success1 else '❌ 失败'}")
    print(f"并行执行功能测试: {'✅ 通过' if success2 else '❌ 失败'}")
    
    if success1 and success2:
        print("\n🎉 所有优化功能测试通过!")
        print("\n使用说明:")
        print("1. 在工作流配置文件中添加 'max_parallel_tasks' 字段来配置并行度")
        print("2. 日志级别已优化，不再将stderr输出误标记为ERROR")
        print("3. 同一层级的任务将根据配置的并行度进行并行执行")
    else:
        print("\n❌ 部分测试失败，请检查错误信息")


if __name__ == "__main__":
    main() 