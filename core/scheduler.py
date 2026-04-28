"""
多源网络爬虫聚合采集框架 - 定时任务调度模块

功能：
1. 定时任务调度（基于 APScheduler）
2. 站点定时爬取配置
3. 增量爬取定时执行
4. 失败任务自动重跑定时任务

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List
from sqlalchemy.orm import Session

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore

from config.settings import settings
from core.task_manager import get_task_manager, TaskManager
from database.models import Site, CrawlTask, SiteStatus, TaskStatus
from database.session import get_session, engine
from utils.logger import get_logger


logger = get_logger('scheduler')


class SchedulerManager:
    """
    定时任务调度管理器
    
    负责管理站点的定时爬取任务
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
        
        self.config = settings.scheduler
        self.task_manager: TaskManager = get_task_manager()
        
        # 创建调度器
        self.scheduler = AsyncIOScheduler()
        
        # 配置持久化存储（使用数据库）
        jobstores = {
            'default': SQLAlchemyJobStore(engine=engine)
        }
        self.scheduler.configure(jobstores=jobstores)
        
        # 已调度的站点任务映射
        self._site_jobs: Dict[int, str] = {}  # site_id -> job_id
        
        self._initialized = True
    
    def start(self):
        """
        启动调度器
        """
        if self.scheduler.running:
            logger.warning("调度器已在运行中")
            return
        
        self.scheduler.start()
        logger.info("定时任务调度器已启动")
        
        # 加载已配置的定时任务
        self._load_scheduled_sites()
        
        # 添加失败任务自动重跑任务
        self._add_auto_retry_job()
    
    def shutdown(self, wait: bool = True):
        """
        关闭调度器
        
        Args:
            wait: 是否等待当前任务完成
        """
        if not self.scheduler.running:
            return
        
        self.scheduler.shutdown(wait=wait)
        logger.info("定时任务调度器已关闭")
    
    def _load_scheduled_sites(self):
        """
        加载数据库中配置的定时任务
        """
        with get_session() as session:
            from database.models import Site, SiteStatus
            
            # 查询配置了定时任务的站点
            sites = session.query(Site).filter(
                Site.schedule_type != 'manual',
                Site.status == SiteStatus.ACTIVE.value,
                Site.is_deleted == False
            ).all()
            
            for site in sites:
                try:
                    self.schedule_site(site.id)
                    logger.info(f"已加载站点定时任务: {site.name} (ID: {site.id})")
                except Exception as e:
                    logger.error(f"加载站点定时任务失败: {site.name}, 错误: {e}")
    
    def _add_auto_retry_job(self):
        """
        添加失败任务自动重跑定时任务
        """
        # 每 5 分钟检查一次失败任务
        job_id = 'auto_retry_failed_tasks'
        
        # 检查是否已存在
        existing_job = self.scheduler.get_job(job_id)
        if existing_job:
            logger.info("失败任务自动重跑任务已存在")
            return
        
        self.scheduler.add_job(
            self._auto_retry_task,
            trigger=IntervalTrigger(minutes=5),
            id=job_id,
            name='自动重跑失败任务',
            replace_existing=True
        )
        
        logger.info("已添加失败任务自动重跑定时任务（每5分钟执行一次）")
    
    async def _auto_retry_task(self):
        """
        自动重跑失败任务的执行函数
        """
        logger.info("开始执行失败任务自动重跑...")
        
        try:
            count = await self.task_manager.auto_retry_failed_tasks()
            if count > 0:
                logger.info(f"自动重跑完成，成功重试 {count} 个失败任务")
            else:
                logger.info("自动重跑完成，没有可重试的失败任务")
        except Exception as e:
            logger.error(f"自动重跑失败任务出错: {e}")
    
    def schedule_site(self, site_id: int) -> Optional[str]:
        """
        为站点添加定时任务
        
        Args:
            site_id: 站点 ID
            
        Returns:
            Optional[str]: 任务 ID（如果成功添加）
        """
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                logger.error(f"站点不存在: {site_id}")
                return None
            
            # 检查是否需要定时任务
            if site.schedule_type == 'manual':
                logger.warning(f"站点 {site.name} 配置为手动执行，不添加定时任务")
                return None
            
            # 如果已存在任务，先移除
            if site_id in self._site_jobs:
                self.remove_site_schedule(site_id)
            
            # 创建任务
            job_id = f'site_crawl_{site_id}'
            job_name = f'定时爬取: {site.name}'
            
            try:
                if site.schedule_type == 'interval':
                    # 间隔执行
                    if not site.schedule_interval:
                        logger.error(f"站点 {site.name} 间隔时间未配置")
                        return None
                    
                    trigger = IntervalTrigger(
                        minutes=site.schedule_interval
                    )
                    
                elif site.schedule_type == 'cron':
                    # Cron 表达式执行
                    if not site.schedule_cron:
                        logger.error(f"站点 {site.name} Cron 表达式未配置")
                        return None
                    
                    # 解析 Cron 表达式
                    # 格式: "分 时 日 月 周"
                    parts = site.schedule_cron.strip().split()
                    if len(parts) != 5:
                        logger.error(f"站点 {site.name} Cron 表达式格式错误: {site.schedule_cron}")
                        return None
                    
                    trigger = CronTrigger(
                        minute=parts[0],
                        hour=parts[1],
                        day=parts[2],
                        month=parts[3],
                        day_of_week=parts[4]
                    )
                else:
                    logger.error(f"未知的调度类型: {site.schedule_type}")
                    return None
                
                # 添加任务
                self.scheduler.add_job(
                    self._run_scheduled_crawl,
                    trigger=trigger,
                    args=[site_id],
                    id=job_id,
                    name=job_name,
                    replace_existing=True
                )
                
                self._site_jobs[site_id] = job_id
                logger.info(f"已添加定时任务: {job_name} (ID: {job_id})")
                
                # 更新站点的下次执行时间
                next_run_time = self.scheduler.get_job(job_id).next_run_time
                if next_run_time:
                    site.next_crawl_at = next_run_time.replace(tzinfo=None)
                    session.commit()
                
                return job_id
                
            except Exception as e:
                logger.error(f"添加定时任务失败: {site.name}, 错误: {e}")
                return None
    
    def remove_site_schedule(self, site_id: int) -> bool:
        """
        移除站点的定时任务
        
        Args:
            site_id: 站点 ID
            
        Returns:
            bool: 是否成功移除
        """
        if site_id not in self._site_jobs:
            logger.warning(f"站点 {site_id} 没有定时任务")
            return False
        
        job_id = self._site_jobs[site_id]
        
        try:
            self.scheduler.remove_job(job_id)
            del self._site_jobs[site_id]
            logger.info(f"已移除定时任务: {job_id}")
            
            # 更新站点状态
            with get_session() as session:
                site = session.query(Site).get(site_id)
                if site:
                    site.next_crawl_at = None
                    session.commit()
            
            return True
        except Exception as e:
            logger.error(f"移除定时任务失败: {job_id}, 错误: {e}")
            return False
    
    async def _run_scheduled_crawl(self, site_id: int):
        """
        执行定时爬取任务
        
        Args:
            site_id: 站点 ID
        """
        logger.info(f"开始执行定时爬取任务: 站点 {site_id}")
        
        try:
            with get_session() as session:
                site = session.query(Site).filter(
                    Site.id == site_id,
                    Site.is_deleted == False
                ).first()
                
                if not site:
                    logger.error(f"站点不存在: {site_id}")
                    return
                
                if site.status != SiteStatus.ACTIVE.value:
                    logger.warning(f"站点 {site.name} 状态不是活跃，跳过定时任务")
                    return
                
                # 检查是否有正在运行的任务
                running_tasks = session.query(CrawlTask).filter(
                    CrawlTask.site_id == site_id,
                    CrawlTask.status == TaskStatus.RUNNING.value,
                    CrawlTask.is_deleted == False
                ).count()
                
                if running_tasks > 0:
                    logger.warning(f"站点 {site.name} 已有正在运行的任务，跳过本次定时任务")
                    return
                
                # 创建任务名称
                now = datetime.now()
                task_name = f"{site.name} - 定时爬取 ({now.strftime('%Y-%m-%d %H:%M')})"
                
                # 确定任务类型
                task_type = 'incremental' if settings.data.enable_incremental_crawl else 'full'
                
                # 创建任务
                task = self.task_manager.create_task(
                    site_id=site_id,
                    name=task_name,
                    task_type=task_type,
                )
                
                logger.info(f"已创建定时任务: {task.name} (ID: {task.id})")
                
                # 启动任务
                await self.task_manager.start_task(task.id)
                
                # 更新站点的最后爬取时间
                site.last_crawl_at = datetime.utcnow()
                
                # 更新下次执行时间
                job_id = self._site_jobs.get(site_id)
                if job_id:
                    job = self.scheduler.get_job(job_id)
                    if job and job.next_run_time:
                        site.next_crawl_at = job.next_run_time.replace(tzinfo=None)
                
                session.commit()
                
                logger.info(f"定时爬取任务执行完成: 站点 {site_id}")
                
        except Exception as e:
            logger.error(f"执行定时爬取任务出错: {e}")
    
    def update_site_schedule(self, site_id: int) -> Optional[str]:
        """
        更新站点的定时任务配置
        
        当站点的调度配置变更时调用此方法
        
        Args:
            site_id: 站点 ID
            
        Returns:
            Optional[str]: 任务 ID
        """
        # 先移除旧任务
        if site_id in self._site_jobs:
            self.remove_site_schedule(site_id)
        
        # 添加新任务
        return self.schedule_site(site_id)
    
    def get_scheduled_jobs(self) -> List[Dict[str, Any]]:
        """
        获取所有已调度的任务
        
        Returns:
            List[Dict]: 任务列表
        """
        jobs = []
        
        for job in self.scheduler.get_jobs():
            jobs.append({
                'id': job.id,
                'name': job.name,
                'next_run_time': str(job.next_run_time) if job.next_run_time else None,
                'trigger': str(job.trigger),
            })
        
        return jobs
    
    def pause_job(self, job_id: str) -> bool:
        """
        暂停任务
        
        Args:
            job_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        try:
            self.scheduler.pause_job(job_id)
            logger.info(f"已暂停任务: {job_id}")
            return True
        except Exception as e:
            logger.error(f"暂停任务失败: {job_id}, 错误: {e}")
            return False
    
    def resume_job(self, job_id: str) -> bool:
        """
        恢复任务
        
        Args:
            job_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        try:
            self.scheduler.resume_job(job_id)
            logger.info(f"已恢复任务: {job_id}")
            return True
        except Exception as e:
            logger.error(f"恢复任务失败: {job_id}, 错误: {e}")
            return False
    
    def run_job_now(self, job_id: str) -> bool:
        """
        立即执行任务
        
        Args:
            job_id: 任务 ID
            
        Returns:
            bool: 是否成功
        """
        try:
            self.scheduler.modify_job(job_id, next_run_time=datetime.now())
            logger.info(f"已触发立即执行任务: {job_id}")
            return True
        except Exception as e:
            logger.error(f"触发立即执行任务失败: {job_id}, 错误: {e}")
            return False
    
    def is_running(self) -> bool:
        """
        检查调度器是否正在运行
        
        Returns:
            bool: 是否正在运行
        """
        return self.scheduler.running


def get_scheduler_manager() -> SchedulerManager:
    """
    获取全局调度器管理器实例
    
    Returns:
        SchedulerManager: 调度器管理器
    """
    return SchedulerManager()
