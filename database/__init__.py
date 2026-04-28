"""
数据库模块
管理数据库连接和模型定义
"""

from .session import get_db, engine, Base
from .models import (
    User, Role, UserRole,
    Site, CrawlTask, CrawlRecord,
    ProxyIP, DeduplicationRecord, FailedTask
)

__all__ = [
    'get_db', 'engine', 'Base',
    'User', 'Role', 'UserRole',
    'Site', 'CrawlTask', 'CrawlRecord',
    'ProxyIP', 'DeduplicationRecord', 'FailedTask'
]
