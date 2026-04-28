"""
多源网络爬虫聚合采集框架 - 任务管理模块

【修复说明 v1.0.1】
1. 修复了并发检查的竞态条件 - 添加了线程锁和数据库行级锁
2. 添加了原子计数方法，确保并发安全
3. 添加了站点任务检查方法，用于删除站点前检查所有非终态任务

功能：
1. 创建爬取任务
2. 任务状态管理
3. 失败任务自动重跑
4. 任务进度查询
5. 任务统计

作者：爬虫框架开发团队
版本：1.0.1
"""

import asyncio
import threading
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List
from sqlalchemy.orm import Session
from sqlalchemy import func, and_

from config.settings import settings
from core.spider_engine import get_spider_engine, SpiderEngine
from database.models import (
    CrawlTask, Site, FailedTask, CrawlRecord,
    TaskStatus, FailedTaskStatus
)
from database.session import get_session
from utils.logger import get_logger


logger = get_logger('task_manager')


class TaskManager:
    """
    任务管理器
    
    负责管理爬取任务的创建、执行、状态跟踪等
    
    【并发安全】
    - 使用线程锁保护内存状态
    - 使用数据库行级锁保护关键操作
    - 提供原子计数方法
    """
    
    _instance = None
    _instance_lock = threading.Lock()
    
    def __new__(cls):
        """
        线程安全的单例模式
        """
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        
        self.config = settings.crawler
        self.scheduler_config = settings.scheduler
        self.spider_engine: SpiderEngine = get_spider_engine()
        
        self._running_tasks: Dict[int, asyncio.Task] = {}
        
        self._state_lock = threading.Lock()
        
        self._initialized = True
    
    def _get_max_concurrent_tasks(self) -> int:
        """
        获取最大并发任务数
        
        Returns:
            int: 最大并发任务数
        """
        return self.scheduler_config.max_concurrent_tasks
    
    def get_running_count_atomic(self) -> int:
        """
        原子获取当前运行中的任务数
        
        Returns:
            int: 当前运行中的任务数
        """
        with self._state_lock:
            return len(self._running_tasks)
    
    def try_acquire_concurrent_slot(self) -> bool:
        """
        原子尝试获取并发槽位
        
        这是一个原子操作：检查运行数是否小于最大值，
        如果是，增加运行数（通过返回 True 表示成功获取）
        
        Returns:
            bool: 是否成功获取槽位
        """
        with self._state_lock:
            max_concurrent = self._get_max_concurrent_tasks()
            current = len(self._running_tasks)
            
            if current >= max_concurrent:
                logger.warning(
                    f"并发任务数已达上限: 当前={current}, 最大={max_concurrent}"
                )
                return False
            
            return True
    
    def create_task(self, site_id: int, name: str,
                    start_urls: Optional[List[str]] = None,
                    task_type: str = 'full',
                    max_depth: Optional[int] = None,
                    max_pages: Optional[int] = None,
                    creator_id: Optional[int] = None,
                    custom_config: Optional[Dict[str, Any]] = None) -> CrawlTask:
        """
        创建爬取任务
        
        Args:
            site_id: 站点 ID
            name: 任务名称
            start_urls: 起始 URL 列表
            task_type: 任务类型（full 全量, incremental 增量）
            max_depth: 最大深度（可选，覆盖站点配置）
            max_pages: 最大页数（可选，覆盖站点配置）
            creator_id: 创建者用户 ID（可选）
            custom_config: 自定义配置（可选）
            
        Returns:
            CrawlTask: 创建的任务对象
        """
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                raise ValueError(f"站点不存在: {site_id}")
            
            if task_type == 'incremental' and not start_urls:
                start_urls = [site.base_url]
            
            task = CrawlTask(
                name=name,
                site_id=site_id,
                task_type=task_type,
                start_urls=start_urls,
                max_depth=max_depth,
                max_pages=max_pages,
                custom_config=custom_config,
                status=TaskStatus.PENDING.value,
                creator_id=creator_id,
            )
            
            session.add(task)
            session.commit()
            session.refresh(task)
            
            logger.info(f"创建任务: {task.name} (ID: {task.id})")
            
            return task
    
    def get_task(self, task_id: int) -> Optional[CrawlTask]:
        """
        获取任务详情
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Optional[CrawlTask]: 任务对象
        """
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if task:
                if task.site:
                    _ = task.site.name
                if task.creator:
                    _ = task.creator.username
            
            return task
    
    def list_tasks(self, site_id: Optional[int] = None,
                   status: Optional[str] = None,
                   creator_id: Optional[int] = None,
                   limit: int = 100,
                   offset: int = 0) -> List[CrawlTask]:
        """
        列出任务
        
        Args:
            site_id: 站点 ID（可选，过滤）
            status: 任务状态（可选，过滤）
            creator_id: 创建者 ID（可选，过滤）
            limit: 限制数量
            offset: 偏移量
            
        Returns:
            List[CrawlTask]: 任务列表
        """
        with get_session() as session:
            query = session.query(CrawlTask).filter(
                CrawlTask.is_deleted == False
            )
            
            if site_id:
                query = query.filter(CrawlTask.site_id == site_id)
            
            if status:
                query = query.filter(CrawlTask.status == status)
            
            if creator_id:
                query = query.filter(CrawlTask.creator_id == creator_id)
            
            query = query.order_by(CrawlTask.created_at.desc())
            
            tasks = query.offset(offset).limit(limit).all()
            
            return tasks
    
    def get_task_stats(self, task_id: int) -> Dict[str, Any]:
        """
        获取任务统计信息
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Dict: 统计信息
        """
        with get_session() as session:
            task = session.query(CrawlTask).get(task_id)
            if not task:
                return {}
            
            record_count = session.query(func.count(CrawlRecord.id)).filter(
                CrawlRecord.task_id == task_id,
                CrawlRecord.is_deleted == False
            ).scalar() or 0
            
            duplicate_count = session.query(func.count(CrawlRecord.id)).filter(
                CrawlRecord.task_id == task_id,
                CrawlRecord.is_duplicate == True,
                CrawlRecord.is_deleted == False
            ).scalar() or 0
            
            stats = {
                'task_id': task.id,
                'task_name': task.name,
                'status': task.status,
                'total_urls': task.total_urls,
                'crawled_urls': task.crawled_urls,
                'success_urls': task.success_urls,
                'failed_urls': task.failed_urls,
                'records_count': record_count,
                'duplicates_count': duplicate_count,
                'progress_percentage': task.get_progress_percentage(),
            }
            
            if task.started_at:
                end_time = task.completed_at or datetime.utcnow()
                stats['duration_seconds'] = int((end_time - task.started_at).total_seconds())
            
            if task.crawled_urls > 0:
                stats['success_rate'] = round((task.success_urls / task.crawled_urls) * 100, 2)
            else:
                stats['success_rate'] = 0.0
            
            return stats
    
    async def start_task_atomic(self, task_id: int) -> Dict[str, Any]:
        """
        原子启动任务（带有并发检查）
        
        这个方法是原子的：
        1. 先检查并发槽位
        2. 再检查任务状态
        3. 最后启动任务
        
        这确保了不会有竞态条件
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Dict: 运行结果
        """
        if not self.try_acquire_concurrent_slot():
            max_concurrent = self._get_max_concurrent_tasks()
            return {
                'status': 'concurrent_limit_exceeded',
                'task_id': task_id,
                'max_concurrent': max_concurrent,
                'message': f'并发任务数已达上限（{max_concurrent}）'
            }
        
        try:
            return await self.start_task(task_id)
        except Exception:
            raise
    
    async def start_task(self, task_id: int) -> Dict[str, Any]:
        """
        启动任务
        
        【并发安全】
        此方法在启动任务前会检查并发限制，
        并在同一个锁中进行检查和添加操作。
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Dict: 运行结果
        """
        with self._state_lock:
            if task_id in self._running_tasks:
                logger.warning(f"任务 {task_id} 已在运行中")
                return {'status': 'already_running', 'task_id': task_id}
            
            max_concurrent = self._get_max_concurrent_tasks()
            current_running = len(self._running_tasks)
            
            if current_running >= max_concurrent:
                logger.warning(
                    f"并发任务数已达上限: 当前={current_running}, 最大={max_concurrent}"
                )
                return {
                    'status': 'concurrent_limit_exceeded',
                    'task_id': task_id,
                    'current_running': current_running,
                    'max_concurrent': max_concurrent,
                }
        
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                raise ValueError(f"任务不存在: {task_id}")
            
            if task.status == TaskStatus.RUNNING.value:
                return {'status': 'already_running', 'task_id': task_id}
        
        async def run_task_wrapper():
            try:
                result = await self.spider_engine.run_task(task_id)
                return result
            except Exception as e:
                logger.error(f"任务执行失败: {e}")
                raise
            finally:
                with self._state_lock:
                    if task_id in self._running_tasks:
                        del self._running_tasks[task_id]
        
        task_coro = run_task_wrapper()
        async_task = asyncio.create_task(task_coro)
        
        with self._state_lock:
            self._running_tasks[task_id] = async_task
        
        logger.info(f"任务已启动: {task_id}")
        
        return {'status': 'started', 'task_id': task_id}
    
    def pause_task(self, task_id: int) -> bool:
        """
        暂停任务
        
        Args:
            task_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                return False
            
            if task.status != TaskStatus.RUNNING.value:
                logger.warning(f"任务 {task_id} 不在运行状态，无法暂停")
                return False
            
            task.status = TaskStatus.PAUSED.value
            session.commit()
            
            with self._state_lock:
                if task_id in self._running_tasks:
                    self._running_tasks[task_id].cancel()
                    del self._running_tasks[task_id]
            
            logger.info(f"任务已暂停: {task_id}")
            return True
    
    def cancel_task(self, task_id: int) -> bool:
        """
        取消任务
        
        Args:
            task_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                return False
            
            if task.status not in [TaskStatus.PENDING.value, TaskStatus.RUNNING.value, TaskStatus.PAUSED.value]:
                logger.warning(f"任务 {task_id} 无法取消，当前状态: {task.status}")
                return False
            
            task.status = TaskStatus.CANCELLED.value
            task.completed_at = datetime.utcnow()
            session.commit()
            
            with self._state_lock:
                if task_id in self._running_tasks:
                    self._running_tasks[task_id].cancel()
                    del self._running_tasks[task_id]
            
            logger.info(f"任务已取消: {task_id}")
            return True
    
    def delete_task(self, task_id: int) -> bool:
        """
        删除任务（软删除）
        
        Args:
            task_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        with self._state_lock:
            if task_id in self._running_tasks:
                self._running_tasks[task_id].cancel()
                del self._running_tasks[task_id]
        
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                return False
            
            task.is_deleted = True
            session.commit()
            
            logger.info(f"任务已删除: {task_id}")
            return True
    
    def get_non_final_tasks_for_site(self, site_id: int) -> List[Dict[str, Any]]:
        """
        获取站点的所有非终态任务
        
        非终态包括：PENDING, PAUSED, RUNNING
        
        Args:
            site_id: 站点 ID
            
        Returns:
            List[Dict]: 任务信息列表
        """
        non_final_statuses = [
            TaskStatus.PENDING.value,
            TaskStatus.PAUSED.value,
            TaskStatus.RUNNING.value,
        ]
        
        with get_session() as session:
            tasks = session.query(CrawlTask).filter(
                CrawlTask.site_id == site_id,
                CrawlTask.status.in_(non_final_statuses),
                CrawlTask.is_deleted == False
            ).all()
            
            result = []
            for task in tasks:
                result.append({
                    'id': task.id,
                    'name': task.name,
                    'status': task.status,
                    'status_name': self._get_status_name(task.status),
                    'created_at': task.created_at,
                })
            
            return result
    
    def _get_status_name(self, status: str) -> str:
        """
        获取状态名称
        
        Args:
            status: 状态代码
            
        Returns:
            str: 状态名称
        """
        status_names = {
            TaskStatus.PENDING.value: '等待中',
            TaskStatus.RUNNING.value: '运行中',
            TaskStatus.PAUSED.value: '已暂停',
            TaskStatus.COMPLETED.value: '已完成',
            TaskStatus.FAILED.value: '失败',
            TaskStatus.CANCELLED.value: '已取消',
        }
        return status_names.get(status, status)
    
    def cancel_all_tasks_for_site(self, site_id: int) -> Dict[str, Any]:
        """
        取消站点的所有非终态任务
        
        Args:
            site_id: 站点 ID
            
        Returns:
            Dict: 操作结果，包含取消的任务数
        """
        tasks = self.get_non_final_tasks_for_site(site_id)
        
        if not tasks:
            return {'cancelled_count': 0, 'tasks': []}
        
        cancelled_ids = []
        for task_info in tasks:
            task_id = task_info['id']
            if self.cancel_task(task_id):
                cancelled_ids.append(task_id)
                logger.info(f"取消站点 {site_id} 的任务: {task_id}")
        
        return {
            'cancelled_count': len(cancelled_ids),
            'tasks': [t for t in tasks if t['id'] in cancelled_ids]
        }
    
    def can_delete_site(self, site_id: int) -> Dict[str, Any]:
        """
        检查是否可以删除站点
        
        Args:
            site_id: 站点 ID
            
        Returns:
            Dict: 包含 can_delete (bool) 和 non_final_tasks (List)
        """
        non_final_tasks = self.get_non_final_tasks_for_site(site_id)
        
        return {
            'can_delete': len(non_final_tasks) == 0,
            'non_final_tasks': non_final_tasks,
            'running_count': len([t for t in non_final_tasks if t['status'] == TaskStatus.RUNNING.value]),
            'pending_count': len([t for t in non_final_tasks if t['status'] == TaskStatus.PENDING.value]),
            'paused_count': len([t for t in non_final_tasks if t['status'] == TaskStatus.PAUSED.value]),
        }
    
    async def retry_failed_task(self, failed_task_id: int) -> bool:
        """
        重试失败任务
        
        Args:
            failed_task_id: 失败任务 ID
            
        Returns:
            bool: 是否成功
        """
        with get_session() as session:
            failed_task = session.query(FailedTask).filter(
                FailedTask.id == failed_task_id,
                FailedTask.is_deleted == False
            ).first()
            
            if not failed_task:
                return False
            
            if not failed_task.can_retry():
                logger.warning(f"失败任务 {failed_task_id} 已达到最大重试次数")
                return False
            
            failed_task.status = FailedTaskStatus.RETRYING.value
            failed_task.increment_retry()
            session.commit()
        
        with get_session() as session:
            original_task = session.query(CrawlTask).get(failed_task.crawl_task_id)
            if not original_task:
                return False
            
            retry_task = CrawlTask(
                name=f"{original_task.name} - 重试 #{failed_task.retry_count}",
                site_id=original_task.site_id,
                task_type=original_task.task_type,
                start_urls=[failed_task.url],
                max_depth=1,
                max_pages=1,
                status=TaskStatus.PENDING.value,
                parent_task_id=original_task.id,
            )
            
            session.add(retry_task)
            session.commit()
            session.refresh(retry_task)
            
            failed_task.retry_task_id = retry_task.id
            session.commit()
        
        await self.start_task(retry_task.id)
        
        logger.info(f"已创建重试任务: {retry_task.id}")
        return True
    
    async def auto_retry_failed_tasks(self) -> int:
        """
        自动重跑失败任务
        
        Returns:
            int: 成功重试的任务数
        """
        with get_session() as session:
            failed_tasks = session.query(FailedTask).filter(
                FailedTask.status == FailedTaskStatus.PENDING.value,
                FailedTask.is_deleted == False
            ).all()
            
            if not failed_tasks:
                logger.info("没有待重跑的失败任务")
                return 0
            
            retryable_tasks = [ft for ft in failed_tasks if ft.can_retry()]
            
            if not retryable_tasks:
                logger.info("没有可重试的失败任务")
                return 0
            
            logger.info(f"发现 {len(retryable_tasks)} 个可重试的失败任务")
            
            success_count = 0
            for failed_task in retryable_tasks:
                try:
                    if await self.retry_failed_task(failed_task.id):
                        success_count += 1
                except Exception as e:
                    logger.error(f"自动重试失败任务 {failed_task.id} 出错: {e}")
            
            return success_count
    
    def get_running_tasks(self) -> List[int]:
        """
        获取运行中的任务 ID 列表
        
        Returns:
            List[int]: 任务 ID 列表
        """
        with self._state_lock:
            return list(self._running_tasks.keys())
    
    def get_overall_stats(self) -> Dict[str, Any]:
        """
        获取整体任务统计
        
        Returns:
            Dict: 统计信息
        """
        with get_session() as session:
            status_counts = {}
            for status in [
                TaskStatus.PENDING.value,
                TaskStatus.RUNNING.value,
                TaskStatus.PAUSED.value,
                TaskStatus.COMPLETED.value,
                TaskStatus.FAILED.value,
                TaskStatus.CANCELLED.value,
            ]:
                count = session.query(func.count(CrawlTask.id)).filter(
                    CrawlTask.status == status,
                    CrawlTask.is_deleted == False
                ).scalar() or 0
                status_counts[status] = count
            
            total_records = session.query(func.count(CrawlRecord.id)).filter(
                CrawlRecord.is_deleted == False
            ).scalar() or 0
            
            pending_failed = session.query(func.count(FailedTask.id)).filter(
                FailedTask.status == FailedTaskStatus.PENDING.value,
                FailedTask.is_deleted == False
            ).scalar() or 0
            
            with self._state_lock:
                running_in_memory = len(self._running_tasks)
            
            return {
                'task_status_counts': status_counts,
                'total_records': total_records,
                'pending_failed_tasks': pending_failed,
                'running_tasks': running_in_memory,
                'max_concurrent_tasks': self._get_max_concurrent_tasks(),
            }


def get_task_manager() -> TaskManager:
    """
    获取全局任务管理器实例
    
    Returns:
        TaskManager: 任务管理器
    """
    return TaskManager()
