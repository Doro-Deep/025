"""
多源网络爬虫聚合采集框架 - 数据库会话管理模块

功能：
1. 创建数据库引擎
2. 配置数据库会话
3. 提供上下文管理器简化数据库操作

作者：爬虫框架开发团队
版本：1.0.0
"""

from contextlib import contextmanager
from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

from config.settings import settings


# 创建数据库引擎
engine = create_engine(
    settings.database.get_database_url(),
    pool_size=settings.database.pool_size,
    max_overflow=settings.database.max_overflow,
    pool_recycle=settings.database.pool_recycle,
    echo=settings.database.echo_sql,
    connect_args={'check_same_thread': False} if settings.database.db_type == 'sqlite' else {}
)

# 创建会话工厂
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# 声明基类
Base = declarative_base()


def get_db() -> Generator[Session, None, None]:
    """
    获取数据库会话的依赖函数
    
    用于 FastAPI 或类似框架的依赖注入
    使用完后自动关闭会话
    
    Yields:
        Session: SQLAlchemy 数据库会话
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@contextmanager
def get_session() -> Generator[Session, None, None]:
    """
    数据库会话上下文管理器
    
    使用 with 语句自动管理会话的创建和关闭
    
    Example:
        >>> with get_session() as session:
        ...     session.query(User).all()
    
    Yields:
        Session: SQLAlchemy 数据库会话
    """
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def init_db():
    """
    初始化数据库
    
    创建所有在 Base 中定义的表
    此方法应该在应用启动时调用一次
    """
    Base.metadata.create_all(bind=engine)


def drop_all_tables():
    """
    删除所有表
    
    警告：此操作不可逆，会删除所有数据！
    仅用于开发环境或测试环境
    """
    Base.metadata.drop_all(bind=engine)
