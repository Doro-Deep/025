"""
多源网络爬虫聚合采集框架 - 数据库模型定义模块

功能：
1. 定义所有数据表的 ORM 模型
2. 定义表之间的关系
3. 包含权限管理、任务管理、代理管理、数据存储等核心表

作者：爬虫框架开发团队
版本：1.0.0
"""

import hashlib
from datetime import datetime
from enum import Enum as PyEnum
from typing import Optional, List, Dict, Any

from sqlalchemy import (
    Column, Integer, String, Text, Boolean, DateTime,
    Float, ForeignKey, UniqueConstraint, Index, JSON
)
from sqlalchemy.orm import relationship
from sqlalchemy.ext.declarative import declared_attr

from database.session import Base


class BaseModel(Base):
    """
    基础模型类
    
    所有其他模型的基类，包含通用字段
    """
    
    __abstract__ = True
    
    id = Column(Integer, primary_key=True, autoincrement=True, comment='主键ID')
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False, comment='创建时间')
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False, comment='更新时间')
    is_deleted = Column(Boolean, default=False, nullable=False, comment='是否删除（软删除）')
    
    def to_dict(self) -> Dict[str, Any]:
        """
        将模型转换为字典
        
        Returns:
            Dict[str, Any]: 包含所有字段的字典
        """
        return {
            column.name: getattr(self, column.name)
            for column in self.__table__.columns
        }
    
    def update_from_dict(self, data: Dict[str, Any]):
        """
        从字典更新模型属性
        
        Args:
            data: 包含要更新字段的字典
        """
        for key, value in data.items():
            if hasattr(self, key) and key != 'id':
                setattr(self, key, value)


class RoleType(PyEnum):
    """
    角色类型枚举
    
    定义系统中的所有角色级别
    """
    SUPER_ADMIN = 'super_admin'      # 超级管理员：拥有所有权限
    ADMIN = 'admin'                  # 管理员：管理用户和任务
    OPERATOR = 'operator'            # 操作员：执行爬取任务
    VIEWER = 'viewer'                # 查看者：只能查看数据


class Role(BaseModel):
    """
    角色表
    
    存储系统中的角色定义
    """
    
    __tablename__ = 'roles'
    
    name = Column(String(50), unique=True, nullable=False, comment='角色名称')
    code = Column(String(50), unique=True, nullable=False, comment='角色代码（英文标识）')
    description = Column(String(200), nullable=True, comment='角色描述')
    permissions = Column(JSON, nullable=True, comment='角色权限列表（JSON格式）')
    
    # 关系
    users = relationship('UserRole', back_populates='role')
    
    def __repr__(self):
        return f"<Role(id={self.id}, name='{self.name}', code='{self.code}')>"


class User(BaseModel):
    """
    用户表
    
    存储系统用户信息，支持权限分级管理
    """
    
    __tablename__ = 'users'
    
    username = Column(String(50), unique=True, nullable=False, index=True, comment='用户名')
    email = Column(String(100), unique=True, nullable=True, index=True, comment='邮箱')
    password_hash = Column(String(255), nullable=False, comment='密码哈希值')
    is_active = Column(Boolean, default=True, nullable=False, comment='是否激活')
    last_login_at = Column(DateTime, nullable=True, comment='最后登录时间')
    
    # 关系
    roles = relationship('UserRole', back_populates='user')
    created_tasks = relationship('CrawlTask', back_populates='creator')
    
    def __repr__(self):
        return f"<User(id={self.id}, username='{self.username}')>"
    
    def set_password(self, password: str):
        """
        设置密码（使用 SHA256 哈希）
        
        Args:
            password: 明文密码
        """
        self.password_hash = hashlib.sha256(password.encode('utf-8')).hexdigest()
    
    def check_password(self, password: str) -> bool:
        """
        验证密码
        
        Args:
            password: 明文密码
            
        Returns:
            bool: 密码是否正确
        """
        return self.password_hash == hashlib.sha256(password.encode('utf-8')).hexdigest()
    
    def has_role(self, role_code: str) -> bool:
        """
        检查用户是否拥有指定角色
        
        Args:
            role_code: 角色代码
            
        Returns:
            bool: 是否拥有该角色
        """
        return any(ur.role.code == role_code for ur in self.roles)
    
    def get_roles(self) -> List[str]:
        """
        获取用户的所有角色代码
        
        Returns:
            List[str]: 角色代码列表
        """
        return [ur.role.code for ur in self.roles]


class UserRole(BaseModel):
    """
    用户-角色关联表
    
    多对多关系表，连接用户和角色
    """
    
    __tablename__ = 'user_roles'
    __table_args__ = (
        UniqueConstraint('user_id', 'role_id', name='uq_user_role'),
    )
    
    user_id = Column(Integer, ForeignKey('users.id', ondelete='CASCADE'), nullable=False, comment='用户ID')
    role_id = Column(Integer, ForeignKey('roles.id', ondelete='CASCADE'), nullable=False, comment='角色ID')
    
    # 关系
    user = relationship('User', back_populates='roles')
    role = relationship('Role', back_populates='users')
    
    def __repr__(self):
        return f"<UserRole(user_id={self.user_id}, role_id={self.role_id})>"


class SiteStatus(PyEnum):
    """
    站点状态枚举
    """
    ACTIVE = 'active'        # 活跃：可以正常爬取
    PAUSED = 'paused'        # 暂停：暂时停止爬取
    BLOCKED = 'blocked'      # 被封禁：检测到被目标网站封禁
    DISABLED = 'disabled'    # 禁用：手动禁用


class Site(BaseModel):
    """
    站点配置表
    
    存储每个需要爬取的网站的配置信息
    支持多站点分布式爬取
    """
    
    __tablename__ = 'sites'
    
    name = Column(String(100), nullable=False, comment='站点名称')
    domain = Column(String(255), unique=True, nullable=False, index=True, comment='站点域名')
    base_url = Column(String(500), nullable=False, comment='站点基础URL')
    description = Column(String(500), nullable=True, comment='站点描述')
    
    # 爬虫配置
    spider_name = Column(String(100), nullable=False, comment='爬虫类名称')
    spider_config = Column(JSON, nullable=True, comment='爬虫特定配置（JSON格式）')
    
    # 爬取策略
    max_depth = Column(Integer, default=3, nullable=False, comment='最大爬取深度')
    max_pages = Column(Integer, default=1000, nullable=False, comment='最大爬取页数')
    allow_domains = Column(JSON, nullable=True, comment='允许的域名列表')
    deny_domains = Column(JSON, nullable=True, comment='禁止的域名列表')
    
    # 调度配置
    schedule_type = Column(String(20), default='manual', comment='调度类型：manual, interval, cron')
    schedule_interval = Column(Integer, nullable=True, comment='调度间隔（分钟），interval 类型使用')
    schedule_cron = Column(String(100), nullable=True, comment='Cron 表达式，cron 类型使用')
    
    # 状态
    status = Column(String(20), default=SiteStatus.ACTIVE.value, nullable=False, comment='站点状态')
    status_reason = Column(String(500), nullable=True, comment='状态变更原因')
    
    # 统计
    total_crawled = Column(Integer, default=0, nullable=False, comment='总爬取数量')
    total_failed = Column(Integer, default=0, nullable=False, comment='总失败数量')
    last_crawl_at = Column(DateTime, nullable=True, comment='最后爬取时间')
    next_crawl_at = Column(DateTime, nullable=True, comment='下次计划爬取时间')
    
    # 关系
    tasks = relationship('CrawlTask', back_populates='site')
    records = relationship('CrawlRecord', back_populates='site')
    
    def __repr__(self):
        return f"<Site(id={self.id}, name='{self.name}', domain='{self.domain}')>"


class TaskStatus(PyEnum):
    """
    任务状态枚举
    """
    PENDING = 'pending'        # 待执行：等待调度
    RUNNING = 'running'        # 执行中：正在爬取
    PAUSED = 'paused'          # 已暂停：用户暂停
    COMPLETED = 'completed'    # 已完成：正常完成
    FAILED = 'failed'          # 失败：执行失败
    CANCELLED = 'cancelled'    # 已取消：用户取消


class CrawlTask(BaseModel):
    """
    爬取任务表
    
    存储每次爬取任务的详细信息
    支持任务管理、失败重跑、增量爬取
    """
    
    __tablename__ = 'crawl_tasks'
    __table_args__ = (
        Index('idx_task_status', 'status'),
        Index('idx_task_site', 'site_id'),
        Index('idx_task_creator', 'creator_id'),
    )
    
    name = Column(String(200), nullable=False, comment='任务名称')
    site_id = Column(Integer, ForeignKey('sites.id', ondelete='CASCADE'), nullable=False, index=True, comment='站点ID')
    
    # 任务类型
    task_type = Column(String(20), default='full', nullable=False, comment='任务类型：full(全量), incremental(增量)')
    
    # 任务配置
    start_urls = Column(JSON, nullable=True, comment='起始URL列表')
    max_depth = Column(Integer, nullable=True, comment='最大深度（覆盖站点配置）')
    max_pages = Column(Integer, nullable=True, comment='最大页数（覆盖站点配置）')
    custom_config = Column(JSON, nullable=True, comment='自定义配置（JSON格式）')
    
    # 状态
    status = Column(String(20), default=TaskStatus.PENDING.value, nullable=False, index=True, comment='任务状态')
    status_message = Column(Text, nullable=True, comment='状态消息（错误信息等）')
    
    # 进度
    total_urls = Column(Integer, default=0, nullable=False, comment='总URL数')
    crawled_urls = Column(Integer, default=0, nullable=False, comment='已爬取URL数')
    success_urls = Column(Integer, default=0, nullable=False, comment='成功URL数')
    failed_urls = Column(Integer, default=0, nullable=False, comment='失败URL数')
    
    # 时间
    started_at = Column(DateTime, nullable=True, comment='开始时间')
    completed_at = Column(DateTime, nullable=True, comment='完成时间')
    estimated_completion_at = Column(DateTime, nullable=True, comment='预计完成时间')
    
    # 创建者
    creator_id = Column(Integer, ForeignKey('users.id', ondelete='SET NULL'), nullable=True, index=True, comment='创建者ID')
    
    # 父任务（用于重跑任务）
    parent_task_id = Column(Integer, ForeignKey('crawl_tasks.id', ondelete='SET NULL'), nullable=True, comment='父任务ID')
    
    # 关系
    site = relationship('Site', back_populates='tasks')
    creator = relationship('User', back_populates='created_tasks')
    records = relationship('CrawlRecord', back_populates='task')
    failed_tasks = relationship('FailedTask', back_populates='crawl_task')
    parent_task = relationship('CrawlTask', remote_side=[id], backref='child_tasks')
    
    def __repr__(self):
        return f"<CrawlTask(id={self.id}, name='{self.name}', status='{self.status}')>"
    
    def get_progress_percentage(self) -> float:
        """
        获取任务完成百分比
        
        Returns:
            float: 完成百分比（0-100）
        """
        if self.total_urls == 0:
            return 0.0
        return round((self.crawled_urls / self.total_urls) * 100, 2)
    
    def get_duration_seconds(self) -> Optional[int]:
        """
        获取任务执行时长（秒）
        
        Returns:
            Optional[int]: 执行秒数，未完成返回 None
        """
        if not self.started_at:
            return None
        end_time = self.completed_at or datetime.utcnow()
        return int((end_time - self.started_at).total_seconds())


class CrawlRecord(BaseModel):
    """
    爬取记录表
    
    存储每条爬取数据的详细信息
    支持数据清洗、去重、持久化
    """
    
    __tablename__ = 'crawl_records'
    __table_args__ = (
        Index('idx_record_url', 'url'),
        Index('idx_record_site', 'site_id'),
        Index('idx_record_task', 'task_id'),
        Index('idx_record_created', 'created_at'),
        UniqueConstraint('url_fingerprint', name='uq_url_fingerprint'),
    )
    
    # 基本信息
    url = Column(String(2000), nullable=False, comment='原始URL')
    url_fingerprint = Column(String(64), unique=True, nullable=False, index=True, comment='URL指纹（MD5）')
    title = Column(String(500), nullable=True, comment='页面标题')
    content = Column(Text, nullable=True, comment='页面原始内容')
    cleaned_content = Column(Text, nullable=True, comment='清洗后的内容')
    
    # 元数据
    meta_data = Column(JSON, nullable=True, comment='元数据（JSON格式，包含作者、时间等）')
    publish_time = Column(DateTime, nullable=True, comment='发布时间（从页面提取）')
    
    # 爬虫信息
    site_id = Column(Integer, ForeignKey('sites.id', ondelete='CASCADE'), nullable=False, index=True, comment='站点ID')
    task_id = Column(Integer, ForeignKey('crawl_tasks.id', ondelete='SET NULL'), nullable=True, index=True, comment='任务ID')
    crawl_depth = Column(Integer, default=0, nullable=False, comment='爬取深度')
    
    # 去重信息
    content_fingerprint = Column(String(64), nullable=True, index=True, comment='内容指纹（MD5）')
    is_duplicate = Column(Boolean, default=False, nullable=False, comment='是否为重复内容')
    duplicate_of = Column(Integer, ForeignKey('crawl_records.id', ondelete='SET NULL'), nullable=True, comment='重复来源ID')
    
    # 响应信息
    response_status = Column(Integer, nullable=True, comment='HTTP响应状态码')
    response_headers = Column(JSON, nullable=True, comment='响应头（JSON格式）')
    response_time = Column(Float, nullable=True, comment='响应时间（秒）')
    
    # 处理状态
    is_cleaned = Column(Boolean, default=False, nullable=False, comment='是否已清洗')
    is_stored = Column(Boolean, default=False, nullable=False, comment='是否已存储到目标库')
    
    # 关系
    site = relationship('Site', back_populates='records')
    task = relationship('CrawlTask', back_populates='records')
    original_record = relationship('CrawlRecord', remote_side=[id], backref='duplicates')
    
    def __repr__(self):
        return f"<CrawlRecord(id={self.id}, url='{self.url[:50]}...')>"
    
    @staticmethod
    def generate_fingerprint(content: str) -> str:
        """
        生成内容指纹
        
        Args:
            content: 原始内容
            
        Returns:
            str: MD5 指纹
        """
        return hashlib.md5(content.encode('utf-8')).hexdigest()
    
    def set_url_fingerprint(self):
        """
        设置 URL 指纹
        """
        self.url_fingerprint = self.generate_fingerprint(self.url)
    
    def set_content_fingerprint(self):
        """
        设置内容指纹
        """
        content = self.cleaned_content or self.content or ''
        self.content_fingerprint = self.generate_fingerprint(content)


class ProxyStatus(PyEnum):
    """
    代理状态枚举
    """
    AVAILABLE = 'available'      # 可用
    UNAVAILABLE = 'unavailable'  # 不可用
    COOLDOWN = 'cooldown'        # 冷却中
    TESTING = 'testing'          # 测试中


class ProxyIP(BaseModel):
    """
    代理IP表
    
    存储代理池中的代理信息
    支持代理轮换、健康检查、失败冷却
    """
    
    __tablename__ = 'proxy_ips'
    __table_args__ = (
        Index('idx_proxy_status', 'status'),
        Index('idx_proxy_type', 'proxy_type'),
        Index('idx_proxy_success', 'success_count'),
    )
    
    ip = Column(String(50), nullable=False, comment='IP地址')
    port = Column(Integer, nullable=False, comment='端口')
    proxy_type = Column(String(10), default='http', nullable=False, comment='代理类型：http, https, socks5')
    
    # 认证信息
    username = Column(String(100), nullable=True, comment='用户名')
    password = Column(String(100), nullable=True, comment='密码')
    
    # 状态
    status = Column(String(20), default=ProxyStatus.AVAILABLE.value, nullable=False, index=True, comment='代理状态')
    status_reason = Column(String(500), nullable=True, comment='状态变更原因')
    
    # 统计
    success_count = Column(Integer, default=0, nullable=False, index=True, comment='成功次数')
    fail_count = Column(Integer, default=0, nullable=False, comment='失败次数')
    total_usage = Column(Integer, default=0, nullable=False, comment='总使用次数')
    
    # 性能
    avg_response_time = Column(Float, nullable=True, comment='平均响应时间（秒）')
    last_response_time = Column(Float, nullable=True, comment='最后一次响应时间（秒）')
    
    # 时间
    last_used_at = Column(DateTime, nullable=True, comment='最后使用时间')
    last_checked_at = Column(DateTime, nullable=True, comment='最后检查时间')
    cooldown_until = Column(DateTime, nullable=True, comment='冷却结束时间')
    
    # 来源
    source = Column(String(50), nullable=True, comment='代理来源：api, file, manual')
    
    def __repr__(self):
        return f"<ProxyIP(id={self.id}, ip='{self.ip}:{self.port}', status='{self.status}')>"
    
    def get_proxy_url(self) -> str:
        """
        获取代理 URL
        
        Returns:
            str: 完整的代理 URL
        """
        auth = ''
        if self.username and self.password:
            auth = f"{self.username}:{self.password}@"
        
        return f"{self.proxy_type}://{auth}{self.ip}:{self.port}"
    
    def get_success_rate(self) -> float:
        """
        获取成功率
        
        Returns:
            float: 成功率（0-100）
        """
        total = self.success_count + self.fail_count
        if total == 0:
            return 0.0
        return round((self.success_count / total) * 100, 2)
    
    def record_success(self, response_time: Optional[float] = None):
        """
        记录成功使用
        
        Args:
            response_time: 响应时间（秒）
        """
        self.success_count += 1
        self.total_usage += 1
        self.last_used_at = datetime.utcnow()
        
        if response_time is not None:
            self.last_response_time = response_time
            # 更新平均响应时间
            if self.avg_response_time is None:
                self.avg_response_time = response_time
            else:
                self.avg_response_time = (self.avg_response_time * (self.total_usage - 1) + response_time) / self.total_usage
    
    def record_failure(self, reason: str = ''):
        """
        记录失败使用
        
        Args:
            reason: 失败原因
        """
        self.fail_count += 1
        self.total_usage += 1
        self.last_used_at = datetime.utcnow()
        self.status_reason = reason[:500] if reason else None


class DeduplicationRecord(BaseModel):
    """
    去重记录表
    
    专门用于去重的快速查询表
    存储 URL 和内容指纹，支持快速查重
    """
    
    __tablename__ = 'deduplication_records'
    __table_args__ = (
        Index('idx_dedup_url_fp', 'url_fingerprint'),
        Index('idx_dedup_content_fp', 'content_fingerprint'),
        Index('idx_dedup_site', 'site_id'),
    )
    
    site_id = Column(Integer, ForeignKey('sites.id', ondelete='CASCADE'), nullable=False, index=True, comment='站点ID')
    url_fingerprint = Column(String(64), nullable=False, index=True, comment='URL指纹')
    content_fingerprint = Column(String(64), nullable=True, index=True, comment='内容指纹')
    original_record_id = Column(Integer, ForeignKey('crawl_records.id', ondelete='CASCADE'), nullable=True, comment='原始记录ID')
    
    def __repr__(self):
        return f"<DeduplicationRecord(id={self.id}, url_fp='{self.url_fingerprint[:16]}...')>"


class FailedTaskStatus(PyEnum):
    """
    失败任务状态枚举
    """
    PENDING = 'pending'        # 待重跑
    RETRYING = 'retrying'      # 重跑中
    RETRY_SUCCESS = 'retry_success'  # 重跑成功
    RETRY_FAILED = 'retry_failed'    # 重跑失败（永久失败）


class FailedTask(BaseModel):
    """
    失败任务表
    
    存储爬取失败的任务详情
    支持自动重跑、失败原因分析
    """
    
    __tablename__ = 'failed_tasks'
    __table_args__ = (
        Index('idx_failed_status', 'status'),
        Index('idx_failed_task', 'crawl_task_id'),
        Index('idx_failed_retry', 'retry_count'),
    )
    
    crawl_task_id = Column(Integer, ForeignKey('crawl_tasks.id', ondelete='CASCADE'), nullable=False, index=True, comment='爬取任务ID')
    url = Column(String(2000), nullable=False, comment='失败的URL')
    
    # 失败信息
    error_type = Column(String(100), nullable=True, comment='错误类型')
    error_message = Column(Text, nullable=True, comment='错误详情')
    http_status_code = Column(Integer, nullable=True, comment='HTTP状态码')
    
    # 重跑信息
    status = Column(String(20), default=FailedTaskStatus.PENDING.value, nullable=False, index=True, comment='状态')
    retry_count = Column(Integer, default=0, nullable=False, comment='已重试次数')
    max_retries = Column(Integer, default=3, nullable=False, comment='最大重试次数')
    last_retry_at = Column(DateTime, nullable=True, comment='最后重试时间')
    next_retry_at = Column(DateTime, nullable=True, comment='下次重试时间')
    
    # 关联的重跑任务
    retry_task_id = Column(Integer, ForeignKey('crawl_tasks.id', ondelete='SET NULL'), nullable=True, comment='重跑任务ID')
    
    # 关系
    crawl_task = relationship('CrawlTask', back_populates='failed_tasks')
    retry_task = relationship('CrawlTask', foreign_keys=[retry_task_id])
    
    def __repr__(self):
        return f"<FailedTask(id={self.id}, url='{self.url[:50]}...', retry_count={self.retry_count})>"
    
    def can_retry(self) -> bool:
        """
        检查是否可以重试
        
        Returns:
            bool: 是否可以重试
        """
        return self.retry_count < self.max_retries and self.status != FailedTaskStatus.RETRY_FAILED.value
    
    def increment_retry(self):
        """
        增加重试计数
        """
        self.retry_count += 1
        self.last_retry_at = datetime.utcnow()
        
        if self.retry_count >= self.max_retries:
            self.status = FailedTaskStatus.RETRY_FAILED.value
