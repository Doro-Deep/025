"""
多源网络爬虫聚合采集框架 - 日志模块

功能：
1. 配置日志输出格式
2. 支持控制台和文件双重输出
3. 支持日志轮转
4. 提供统一的日志获取接口

作者：爬虫框架开发团队
版本：1.0.0
"""

import os
import logging
from logging.handlers import RotatingFileHandler
from typing import Optional

from config.settings import settings


_loggers = {}


def setup_logger(name: str = 'crawler', log_level: Optional[str] = None) -> logging.Logger:
    """
    配置并获取日志记录器
    
    Args:
        name: 日志记录器名称
        log_level: 日志级别（DEBUG, INFO, WARNING, ERROR, CRITICAL）
        
    Returns:
        logging.Logger: 配置好的日志记录器
    """
    global _loggers
    
    if name in _loggers:
        return _loggers[name]
    
    # 使用配置的日志级别
    level = getattr(logging, (log_level or settings.log.log_level).upper(), logging.INFO)
    
    # 创建日志记录器
    logger = logging.getLogger(name)
    logger.setLevel(level)
    
    # 避免重复添加处理器
    if logger.handlers:
        _loggers[name] = logger
        return logger
    
    # 创建格式化器
    formatter = logging.Formatter(settings.log.log_format)
    
    # 控制台输出
    if settings.log.log_to_console:
        console_handler = logging.StreamHandler()
        console_handler.setLevel(level)
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
    
    # 文件输出
    if settings.log.log_to_file:
        # 确保日志目录存在
        log_dir = os.path.dirname(settings.log.log_file_path)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir, exist_ok=True)
        
        # 创建轮转文件处理器
        file_handler = RotatingFileHandler(
            settings.log.log_file_path,
            maxBytes=settings.log.log_file_max_size * 1024 * 1024,
            backupCount=settings.log.log_file_backup_count,
            encoding='utf-8'
        )
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    _loggers[name] = logger
    return logger


def get_logger(name: str = 'crawler') -> logging.Logger:
    """
    获取日志记录器
    
    如果日志记录器尚未配置，则使用默认配置创建
    
    Args:
        name: 日志记录器名称
        
    Returns:
        logging.Logger: 日志记录器
    """
    if name not in _loggers:
        return setup_logger(name)
    return _loggers[name]
