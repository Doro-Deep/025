"""
多源网络爬虫聚合采集框架 - 核心配置模块

功能：
1. 数据库配置
2. 爬虫运行参数配置
3. 代理配置
4. 权限配置
5. 日志配置

作者：爬虫框架开发团队
版本：1.0.0
"""

import os
from typing import List, Optional
from dataclasses import dataclass, field
from urllib.parse import quote_plus


@dataclass
class DatabaseConfig:
    """
    数据库配置类
    
    支持 MySQL、PostgreSQL、SQLite 三种数据库
    默认使用 SQLite 便于快速启动
    """
    
    # 数据库类型：mysql, postgresql, sqlite
    db_type: str = field(default_factory=lambda: os.getenv('DB_TYPE', 'sqlite'))
    
    # MySQL 配置
    mysql_host: str = field(default_factory=lambda: os.getenv('MYSQL_HOST', 'localhost'))
    mysql_port: int = field(default_factory=lambda: int(os.getenv('MYSQL_PORT', '3306')))
    mysql_user: str = field(default_factory=lambda: os.getenv('MYSQL_USER', 'root'))
    mysql_password: str = field(default_factory=lambda: os.getenv('MYSQL_PASSWORD', ''))
    mysql_database: str = field(default_factory=lambda: os.getenv('MYSQL_DATABASE', 'crawler_db'))
    mysql_charset: str = 'utf8mb4'
    
    # PostgreSQL 配置
    pg_host: str = field(default_factory=lambda: os.getenv('PG_HOST', 'localhost'))
    pg_port: int = field(default_factory=lambda: int(os.getenv('PG_PORT', '5432')))
    pg_user: str = field(default_factory=lambda: os.getenv('PG_USER', 'postgres'))
    pg_password: str = field(default_factory=lambda: os.getenv('PG_PASSWORD', ''))
    pg_database: str = field(default_factory=lambda: os.getenv('PG_DATABASE', 'crawler_db'))
    
    # SQLite 配置
    sqlite_path: str = field(default_factory=lambda: os.getenv('SQLITE_PATH', './data/crawler.db'))
    
    # 连接池配置
    pool_size: int = field(default_factory=lambda: int(os.getenv('DB_POOL_SIZE', '10')))
    max_overflow: int = field(default_factory=lambda: int(os.getenv('DB_MAX_OVERFLOW', '20')))
    pool_recycle: int = field(default_factory=lambda: int(os.getenv('DB_POOL_RECYCLE', '3600')))
    echo_sql: bool = field(default_factory=lambda: os.getenv('DB_ECHO', 'false').lower() == 'true')
    
    def get_database_url(self) -> str:
        """
        获取数据库连接 URL
        
        根据配置的数据库类型返回对应的连接字符串
        
        Returns:
            str: 数据库连接 URL
        """
        if self.db_type == 'mysql':
            # MySQL 需要使用 pymysql 驱动
            password = quote_plus(self.mysql_password) if self.mysql_password else ''
            return (
                f"mysql+pymysql://{self.mysql_user}:{password}@"
                f"{self.mysql_host}:{self.mysql_port}/{self.mysql_database}"
                f"?charset={self.mysql_charset}"
            )
        elif self.db_type == 'postgresql':
            # PostgreSQL 使用 psycopg2 驱动
            password = quote_plus(self.pg_password) if self.pg_password else ''
            return (
                f"postgresql+psycopg2://{self.pg_user}:{password}@"
                f"{self.pg_host}:{self.pg_port}/{self.pg_database}"
            )
        else:
            # SQLite (默认)
            # 确保目录存在
            sqlite_dir = os.path.dirname(self.sqlite_path)
            if sqlite_dir and not os.path.exists(sqlite_dir):
                os.makedirs(sqlite_dir, exist_ok=True)
            return f"sqlite:///{self.sqlite_path}"


@dataclass
class CrawlerConfig:
    """
    爬虫运行配置类
    
    管理爬虫的核心运行参数，包括并发数、超时、重试策略等
    """
    
    # 并发配置
    max_concurrent_requests: int = field(default_factory=lambda: int(os.getenv('MAX_CONCURRENT_REQUESTS', '10')))
    max_concurrent_per_site: int = field(default_factory=lambda: int(os.getenv('MAX_CONCURRENT_PER_SITE', '3')))
    
    # 请求超时配置（秒）
    request_timeout: int = field(default_factory=lambda: int(os.getenv('REQUEST_TIMEOUT', '30')))
    connect_timeout: int = field(default_factory=lambda: int(os.getenv('CONNECT_TIMEOUT', '10')))
    
    # 重试配置
    max_retries: int = field(default_factory=lambda: int(os.getenv('MAX_RETRIES', '3')))
    retry_delay: float = field(default_factory=lambda: float(os.getenv('RETRY_DELAY', '1.0')))
    retry_backoff_factor: float = field(default_factory=lambda: float(os.getenv('RETRY_BACKOFF_FACTOR', '2.0')))
    
    # 下载延迟配置（秒）- 用于防封禁
    download_delay: float = field(default_factory=lambda: float(os.getenv('DOWNLOAD_DELAY', '0.5')))
    random_delay_range: float = field(default_factory=lambda: float(os.getenv('RANDOM_DELAY_RANGE', '0.3')))
    
    # 失败重试 HTTP 状态码
    retry_http_codes: List[int] = field(default_factory=lambda: [429, 500, 502, 503, 504])
    
    # 自动重试时间间隔（秒）
    auto_retry_interval: int = field(default_factory=lambda: int(os.getenv('AUTO_RETRY_INTERVAL', '300')))
    
    # 最大失败次数后标记为永久失败
    max_failed_attempts: int = field(default_factory=lambda: int(os.getenv('MAX_FAILED_ATTEMPTS', '5')))


@dataclass
class ProxyConfig:
    """
    代理配置类
    
    管理代理池的配置参数
    """
    
    # 是否启用代理
    enable_proxy: bool = field(default_factory=lambda: os.getenv('ENABLE_PROXY', 'false').lower() == 'true')
    
    # 代理类型：http, https, socks5
    proxy_type: str = field(default_factory=lambda: os.getenv('PROXY_TYPE', 'http'))
    
    # 代理池来源：可以是 API 接口或本地文件
    proxy_source: str = field(default_factory=lambda: os.getenv('PROXY_SOURCE', 'api'))
    
    # 代理 API 地址（如果使用 API 来源）
    proxy_api_url: Optional[str] = field(default_factory=lambda: os.getenv('PROXY_API_URL'))
    
    # 代理文件路径（如果使用文件来源）
    proxy_file_path: Optional[str] = field(default_factory=lambda: os.getenv('PROXY_FILE_PATH'))
    
    # 代理检查配置
    proxy_check_url: str = field(default_factory=lambda: os.getenv('PROXY_CHECK_URL', 'http://httpbin.org/ip'))
    proxy_check_timeout: int = field(default_factory=lambda: int(os.getenv('PROXY_CHECK_TIMEOUT', '5')))
    
    # 代理轮换策略
    # random: 随机选择
    # round_robin: 轮询
    # weighted: 按成功率权重
    proxy_rotation_strategy: str = field(default_factory=lambda: os.getenv('PROXY_ROTATION_STRATEGY', 'random'))
    
    # 代理健康检查间隔（秒）
    proxy_health_check_interval: int = field(default_factory=lambda: int(os.getenv('PROXY_HEALTH_CHECK_INTERVAL', '60')))
    
    # 代理最大使用次数（0 表示不限制）
    max_proxy_usage: int = field(default_factory=lambda: int(os.getenv('MAX_PROXY_USAGE', '0')))
    
    # 代理失败后冷却时间（秒）
    proxy_cooldown_time: int = field(default_factory=lambda: int(os.getenv('PROXY_COOLDOWN_TIME', '300')))


@dataclass
class AntiBanConfig:
    """
    防封禁策略配置类
    
    管理各种防封禁机制的配置参数
    """
    
    # 是否启用防封禁策略
    enable_anti_ban: bool = field(default_factory=lambda: os.getenv('ENABLE_ANTI_BAN', 'true').lower() == 'true')
    
    # User-Agent 轮换
    enable_user_agent_rotation: bool = field(default_factory=lambda: os.getenv('ENABLE_UA_ROTATION', 'true').lower() == 'true')
    
    # Cookie 管理
    enable_cookie_management: bool = field(default_factory=lambda: os.getenv('ENABLE_COOKIE_MANAGEMENT', 'true').lower() == 'true')
    
    # 请求头随机化
    enable_header_randomization: bool = field(default_factory=lambda: os.getenv('ENABLE_HEADER_RANDOMIZATION', 'true').lower() == 'true')
    
    # 自动降速（当检测到封禁时自动降低请求频率）
    enable_auto_throttle: bool = field(default_factory=lambda: os.getenv('ENABLE_AUTO_THROTTLE', 'true').lower() == 'true')
    
    # 检测封禁的标志
    ban_detection_keywords: List[str] = field(default_factory=lambda: [
        '访问被拒绝',
        '禁止访问',
        'blocked',
        'forbidden',
        'too many requests',
        'rate limit',
        'captcha',
        '验证码'
    ])
    
    # 触发封禁检测的 HTTP 状态码
    ban_detection_codes: List[int] = field(default_factory=lambda: [403, 429, 451, 503])
    
    # 自动降速系数
    throttle_factor: float = field(default_factory=lambda: float(os.getenv('THROTTLE_FACTOR', '2.0')))
    
    # 封禁后等待时间（秒）
    ban_wait_time: int = field(default_factory=lambda: int(os.getenv('BAN_WAIT_TIME', '60')))


@dataclass
class AuthConfig:
    """
    权限配置类
    
    管理用户权限和角色配置
    """
    
    # 超级管理员配置
    super_admin_username: str = field(default_factory=lambda: os.getenv('SUPER_ADMIN_USERNAME', 'admin'))
    super_admin_password: str = field(default_factory=lambda: os.getenv('SUPER_ADMIN_PASSWORD', 'admin123'))
    super_admin_email: str = field(default_factory=lambda: os.getenv('SUPER_ADMIN_EMAIL', 'admin@example.com'))
    
    # JWT 配置（如果需要 API 认证）
    jwt_secret_key: str = field(default_factory=lambda: os.getenv('JWT_SECRET_KEY', 'your-secret-key-change-in-production'))
    jwt_algorithm: str = 'HS256'
    jwt_access_token_expire_minutes: int = field(default_factory=lambda: int(os.getenv('JWT_EXPIRE_MINUTES', '1440')))
    
    # 密码加密配置
    password_hash_rounds: int = 12


@dataclass
class LogConfig:
    """
    日志配置类
    
    管理日志输出的配置参数
    """
    
    # 日志级别：DEBUG, INFO, WARNING, ERROR, CRITICAL
    log_level: str = field(default_factory=lambda: os.getenv('LOG_LEVEL', 'INFO'))
    
    # 日志格式
    log_format: str = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    # 日志文件路径
    log_file_path: str = field(default_factory=lambda: os.getenv('LOG_FILE_PATH', './logs/crawler.log'))
    
    # 日志文件最大大小（MB）
    log_file_max_size: int = field(default_factory=lambda: int(os.getenv('LOG_FILE_MAX_SIZE', '10')))
    
    # 日志文件备份数量
    log_file_backup_count: int = field(default_factory=lambda: int(os.getenv('LOG_FILE_BACKUP_COUNT', '5')))
    
    # 是否输出到控制台
    log_to_console: bool = field(default_factory=lambda: os.getenv('LOG_TO_CONSOLE', 'true').lower() == 'true')
    
    # 是否输出到文件
    log_to_file: bool = field(default_factory=lambda: os.getenv('LOG_TO_FILE', 'true').lower() == 'true')


@dataclass
class DataConfig:
    """
    数据处理配置类
    
    管理数据清洗、去重、持久化的配置
    """
    
    # 去重配置
    enable_deduplication: bool = field(default_factory=lambda: os.getenv('ENABLE_DEDUPLICATION', 'true').lower() == 'true')
    
    # 去重字段（用于计算 MD5 指纹）
    deduplication_fields: List[str] = field(default_factory=lambda: ['title', 'url', 'content'])
    
    # 去重存储方式：memory, redis, database
    deduplication_storage: str = field(default_factory=lambda: os.getenv('DEDUPLICATION_STORAGE', 'database'))
    
    # Redis 配置（如果使用 Redis 去重）
    redis_host: str = field(default_factory=lambda: os.getenv('REDIS_HOST', 'localhost'))
    redis_port: int = field(default_factory=lambda: int(os.getenv('REDIS_PORT', '6379')))
    redis_db: int = field(default_factory=lambda: int(os.getenv('REDIS_DB', '0')))
    redis_password: Optional[str] = field(default_factory=lambda: os.getenv('REDIS_PASSWORD'))
    
    # 数据清洗配置
    enable_cleaning: bool = field(default_factory=lambda: os.getenv('ENABLE_CLEANING', 'true').lower() == 'true')
    
    # 要移除的 HTML 标签
    remove_html_tags: bool = True
    
    # 要移除的空白字符
    trim_whitespace: bool = True
    
    # 批量插入大小
    batch_insert_size: int = field(default_factory=lambda: int(os.getenv('BATCH_INSERT_SIZE', '100')))
    
    # 增量爬取配置
    enable_incremental_crawl: bool = field(default_factory=lambda: os.getenv('ENABLE_INCREMENTAL_CRAWL', 'true').lower() == 'true')
    
    # 增量爬取时间窗口（天）- 只爬取此时间范围内更新的数据
    incremental_time_window: int = field(default_factory=lambda: int(os.getenv('INCREMENTAL_TIME_WINDOW', '7')))


@dataclass
class SchedulerConfig:
    """
    定时任务配置类
    
    管理定时增量爬取的配置
    """
    
    # 是否启用定时任务
    enable_scheduler: bool = field(default_factory=lambda: os.getenv('ENABLE_SCHEDULER', 'false').lower() == 'true')
    
    # 调度器类型：apscheduler, celery
    scheduler_type: str = field(default_factory=lambda: os.getenv('SCHEDULER_TYPE', 'apscheduler'))
    
    # 默认执行时间表达式（Cron 格式）
    # 默认每天凌晨 2 点执行
    default_cron_expression: str = field(default_factory=lambda: os.getenv('DEFAULT_CRON_EXPRESSION', '0 2 * * *'))
    
    # 任务执行超时时间（秒）
    task_timeout: int = field(default_factory=lambda: int(os.getenv('TASK_TIMEOUT', '86400')))
    
    # 任务最大并发执行数
    max_concurrent_tasks: int = field(default_factory=lambda: int(os.getenv('MAX_CONCURRENT_TASKS', '3')))


class Settings:
    """
    全局设置类
    
    整合所有配置模块，提供统一的配置访问接口
    
    使用单例模式确保全局只有一个配置实例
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
        
        # 初始化各配置模块
        self.database = DatabaseConfig()
        self.crawler = CrawlerConfig()
        self.proxy = ProxyConfig()
        self.anti_ban = AntiBanConfig()
        self.auth = AuthConfig()
        self.log = LogConfig()
        self.data = DataConfig()
        self.scheduler = SchedulerConfig()
        
        # 项目根目录
        self.project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        
        # 确保必要的目录存在
        self._ensure_directories()
        
        self._initialized = True
    
    def _ensure_directories(self):
        """
        确保必要的目录存在
        
        创建日志目录、数据目录等
        """
        directories = [
            os.path.dirname(self.log.log_file_path),
            os.path.dirname(self.database.sqlite_path),
            './data',
            './logs',
            './output'
        ]
        
        for directory in directories:
            if directory and not os.path.exists(directory):
                os.makedirs(directory, exist_ok=True)
    
    @classmethod
    def reload(cls):
        """
        重新加载配置
        
        在运行时修改环境变量后，可以调用此方法刷新配置
        """
        cls._instance = None
        return cls()


def get_settings() -> Settings:
    """
    获取全局配置实例
    
    使用工厂函数获取配置实例，确保单例模式
    
    Returns:
        Settings: 全局配置实例
    """
    return Settings()


# 默认配置实例
settings = get_settings()
