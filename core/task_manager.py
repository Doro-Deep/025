"""
多源网络爬虫聚合采集框架 - 任务管理模块

功能：
1. 创建爬取任务
2. 任务状态管理
3. 失败任务自动重跑
4. 任务进度查询
5. 任务统计

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List
from sqlalchemy.orm import Session
from sqlalchemy import func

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
    """
    
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        
        self.config = settings.crawler
        self.spider_engine: SpiderEngine = get_spider_engine()
        
        # 运行中的任务
        self._running_tasks: Dict[int, asyncio.Task] = {}
        
        self._initialized = True
    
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
            # 检查站点是否存在
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                raise ValueError(f"站点不存在: {site_id}")
            
            # 如果是增量爬取且没有指定起始 URL，使用站点配置
            if task_type == 'incremental' and not start_urls:
                start_urls = [site.base_url]
            
            # 创建任务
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
                # 加载关联对象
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
            
            # 按创建时间倒序排列
            query = query.order_by(CrawlTask.created_at.desc())
            
            # 分页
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
            
            # 计算记录数
            record_count = session.query(func.count(CrawlRecord.id)).filter(
                CrawlRecord.task_id == task_id,
                CrawlRecord.is_deleted == False
            ).scalar() or 0
            
            # 计算重复记录数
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
            
            # 计算耗时
            if task.started_at:
                end_time = task.completed_at or datetime.utcnow()
                stats['duration_seconds'] = int((end_time - task.started_at).total_seconds())
            
            # 计算成功率
            if task.crawled_urls > 0:
                stats['success_rate'] = round((task.success_urls / task.crawled_urls) * 100, 2)
            else:
                stats['success_rate'] = 0.0
            
            return stats
    
    async def start_task(self, task_id: int) -> Dict[str, Any]:
        """
        启动任务
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Dict: 运行结果
        """
        # 检查任务是否已在运行
        if task_id in self._running_tasks:
            logger.warning(f"任务 {task_id} 已在运行中")
            return {'status': 'already_running', 'task_id': task_id}
        
        # 更新任务状态
        with get_session() as session:
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                raise ValueError(f"任务不存在: {task_id}")
            
            if task.status == TaskStatus.RUNNING.value:
                return {'status': 'already_running', 'task_id': task_id}
        
        # 创建异步任务
        async def run_task_wrapper():
            try:
                result = await self.spider_engine.run_task(task_id)
                return result
            except Exception as e:
                logger.error(f"任务执行失败: {e}")
                raise
            finally:
                # 从运行中任务移除
                if task_id in self._running_tasks:
                    del self._running_tasks[task_id]
        
        # 启动任务
        task_coro = run_task_wrapper()
        async_task = asyncio.create_task(task_coro)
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
            
            # 更新状态
            task.status = TaskStatus.PAUSED.value
            session.commit()
            
            # 取消异步任务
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
            
            # 更新状态
            task.status = TaskStatus.CANCELLED.value
            task.completed_at = datetime.utcnow()
            session.commit()
            
            # 取消异步任务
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
        # 先取消运行中的任务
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
            
            # 更新失败任务状态
            failed_task.status = FailedTaskStatus.RETRYING.value
            failed_task.increment_retry()
            session.commit()
        
        # 创建重试任务
        with get_session() as session:
            original_task = session.query(CrawlTask).get(failed_task.crawl_task_id)
            if not original_task:
                return False
            
            # 创建新的重跑任务
            retry_task = CrawlTask(
                name=f"{original_task.name} - 重试 #{failed_task.retry_count}",
                site_id=original_task.site_id,
                task_type=original_task.task_type,
                start_urls=[failed_task.url],
                max_depth=1,  # 只爬取失败的页面
                max_pages=1,
                status=TaskStatus.PENDING.value,
                parent_task_id=original_task.id,
            )
            
            session.add(retry_task)
            session.commit()
            session.refresh(retry_task)
            
            # 更新失败任务的关联
            failed_task.retry_task_id = retry_task.id
            session.commit()
        
        # 启动重试任务
        await self.start_task(retry_task.id)
        
        logger.info(f"已创建重试任务: {retry_task.id}")
        return True
    
    async def auto_retry_failed_tasks(self) -> int:
        """
        自动重跑失败任务
        
        扫描所有待重跑的失败任务并自动重试
        
        Returns:
            int: 成功重试的任务数
        """
        with get_session() as session:
            # 查询待重跑的失败任务
            failed_tasks = session.query(FailedTask).filter(
                FailedTask.status == FailedTaskStatus.PENDING.value,
                FailedTask.is_deleted == False
            ).all()
            
            if not failed_tasks:
                logger.info("没有待重跑的失败任务")
                return 0
            
            # 筛选可以重试的任务
            retryable_tasks = [ft for ft in failed_tasks if ft.can_retry()]
            
            if not retryable_tasks:
                logger.info("没有可重试的失败任务")
                return 0
            
            logger.info(f"发现 {len(retryable_tasks)} 个可重试的失败任务")
            
            # 逐个重试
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
        return list(self._running_tasks.keys())
    
    def get_overall_stats(self) -> Dict[str, Any]:
        """
        获取整体任务统计
        
        Returns:
            Dict: 统计信息
        """
        with get_session() as session:
            # 统计各状态的任务数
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
            
            # 统计总记录数
            total_records = session.query(func.count(CrawlRecord.id)).filter(
                CrawlRecord.is_deleted == False
            ).scalar() or 0
            
            # 统计失败任务数
            pending_failed = session.query(func.count(FailedTask.id)).filter(
                FailedTask.status == FailedTaskStatus.PENDING.value,
                FailedTask.is_deleted == False
            ).scalar() or 0
            
            return {
                'task_status_counts': status_counts,
                'total_records': total_records,
                'pending_failed_tasks': pending_failed,
                'running_tasks': len(self._running_tasks),
            }


def get_task_manager() -> TaskManager:
    """
    获取全局任务管理器实例
    
    Returns:
        TaskManager: 任务管理器
    """
    return TaskManager()
