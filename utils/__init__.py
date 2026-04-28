"""
工具模块
包含通用工具函数、权限管理、日志等
"""

from .logger import setup_logger, get_logger
from .auth import AuthManager, PermissionChecker, require_permission
from .helpers import (
    random_delay, generate_user_agent, extract_domain,
    clean_html, truncate_string, calculate_md5
)

__all__ = [
    'setup_logger', 'get_logger',
    'AuthManager', 'PermissionChecker', 'require_permission',
    'random_delay', 'generate_user_agent', 'extract_domain',
    'clean_html', 'truncate_string', 'calculate_md5'
]
