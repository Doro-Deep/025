"""
核心模块
包含爬虫框架的核心功能
"""

from .proxy_manager import ProxyManager, get_proxy_manager
from .request_scheduler import RequestScheduler, Request, Response
from .spider_engine import SpiderEngine, BaseSpider
from .data_processor import DataProcessor, Deduplicator, DataCleaner
from .task_manager import TaskManager, get_task_manager

__all__ = [
    'ProxyManager', 'get_proxy_manager',
    'RequestScheduler', 'Request', 'Response',
    'SpiderEngine', 'BaseSpider',
    'DataProcessor', 'Deduplicator', 'DataCleaner',
    'TaskManager', 'get_task_manager'
]
