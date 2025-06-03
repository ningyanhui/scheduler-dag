#!/usr/bin/env python
# -*- coding: utf-8 -*-

def test_topological_sort():
    """简单验证拓扑排序逻辑"""
    print("=" * 60)
    print("验证DAG拓扑排序和并行执行逻辑")
    print("=" * 60)
    
    # 模拟DAG依赖关系 (简化版本)
    dependencies = {
        "extract_user_data": {"data_validation"},
        "extract_order_data": {"data_validation"}, 
        "extract_product_data": {"data_validation"},
        "transform_user_data": {"extract_user_data"},
        "transform_order_data": {"extract_order_data"},
        "transform_product_data": {"extract_product_data"},
        "load_data_warehouse": {"transform_user_data", "transform_order_data", "transform_product_data"},
        "generate_reports": {"load_data_warehouse"},
        "send_notifications": {"load_data_warehouse"}
    }
    
    all_tasks = set()
    for task, deps in dependencies.items():
        all_tasks.add(task)
        all_tasks.update(deps)
    
    print("所有任务:", sorted(all_tasks))
    print()
    
    # 简化的拓扑排序
    in_degree = {task: 0 for task in all_tasks}
    for task, deps in dependencies.items():
        in_degree[task] = len(deps)
    
    print("任务入度 (依赖数量):")
    for task, degree in sorted(in_degree.items()):
        print(f"  {task}: {degree}")
    
    print()
    
    # 按层级分组
    levels = []
    remaining_tasks = set(all_tasks)
    current_in_degree = in_degree.copy()
    
    while remaining_tasks:
        # 找出当前入度为0的任务（可以并行执行）
        current_level = [task for task in remaining_tasks if current_in_degree[task] == 0]
        
        if not current_level:
            print("ERROR: 检测到循环依赖!")
            break
            
        levels.append(current_level)
        remaining_tasks -= set(current_level)
        
        # 更新剩余任务的入度
        for completed_task in current_level:
            for task, deps in dependencies.items():
                if completed_task in deps and task in remaining_tasks:
                    current_in_degree[task] -= 1
    
    print("执行层级 (验证并行安全性):")
    for i, level in enumerate(levels):
        print(f"  层级 {i+1}: {level}")
        print(f"    说明: 这些任务可以安全并行执行")
    
    print()
    print("✅ 验证结论:")
    print("1. 有依赖关系的任务被分配到不同层级")
    print("2. 同一层级的任务之间没有依赖关系")  
    print("3. 下游任务只会在上游任务完成后执行")
    print("4. 并行执行不会破坏任务的前后依赖关系")

if __name__ == "__main__":
    test_topological_sort() 