"""
多源网络爬虫聚合采集框架 - 权限管理模块

功能：
1. 用户认证（登录/登出）
2. 权限检查
3. 角色管理
4. 权限装饰器

权限级别（从高到低）：
- SUPER_ADMIN: 超级管理员（拥有所有权限）
- ADMIN: 管理员（管理用户和任务）
- OPERATOR: 操作员（执行爬取任务）
- VIEWER: 查看者（只能查看数据）

作者：爬虫框架开发团队
版本：1.0.0
"""

from datetime import datetime, timedelta
from functools import wraps
from typing import Optional, List, Callable, Any

from sqlalchemy.orm import Session

from config.settings import settings
from database.models import User, Role, UserRole, RoleType
from database.session import get_session
from utils.logger import get_logger


logger = get_logger('auth')


class PermissionDeniedError(Exception):
    """权限拒绝异常"""
    pass


class AuthManager:
    """
    认证管理器
    
    处理用户登录、登出、权限验证等核心功能
    """
    
    def __init__(self):
        self._current_user: Optional[User] = None
    
    def login(self, username: str, password: str) -> Optional[User]:
        """
        用户登录
        
        Args:
            username: 用户名
            password: 密码
            
        Returns:
            Optional[User]: 登录成功返回用户对象，失败返回 None
        """
        with get_session() as session:
            user = session.query(User).filter(
                User.username == username,
                User.is_active == True,
                User.is_deleted == False
            ).first()
            
            if user and user.check_password(password):
                user.last_login_at = datetime.utcnow()
                session.commit()
                self._current_user = user
                logger.info(f"用户 '{username}' 登录成功")
                return user
            
            logger.warning(f"用户 '{username}' 登录失败")
            return None
    
    def logout(self):
        """
        用户登出
        """
        if self._current_user:
            logger.info(f"用户 '{self._current_user.username}' 登出")
        self._current_user = None
    
    def get_current_user(self) -> Optional[User]:
        """
        获取当前登录用户
        
        Returns:
            Optional[User]: 当前用户对象
        """
        return self._current_user
    
    def set_current_user(self, user: Optional[User]):
        """
        设置当前用户（用于模拟登录或API认证）
        
        Args:
            user: 用户对象
        """
        self._current_user = user
    
    def has_role(self, user: User, role_code: str) -> bool:
        """
        检查用户是否拥有指定角色
        
        Args:
            user: 用户对象
            role_code: 角色代码
            
        Returns:
            bool: 是否拥有该角色
        """
        if not user:
            return False
        
        # 超级管理员拥有所有权限
        if any(ur.role.code == RoleType.SUPER_ADMIN.value for ur in user.roles):
            return True
        
        return any(ur.role.code == role_code for ur in user.roles)
    
    def has_any_role(self, user: User, role_codes: List[str]) -> bool:
        """
        检查用户是否拥有任一角色
        
        Args:
            user: 用户对象
            role_codes: 角色代码列表
            
        Returns:
            bool: 是否拥有任一角色
        """
        return any(self.has_role(user, code) for code in role_codes)
    
    def has_permission(self, user: User, permission: str) -> bool:
        """
        检查用户是否拥有指定权限
        
        Args:
            user: 用户对象
            permission: 权限标识
            
        Returns:
            bool: 是否拥有该权限
        """
        if not user:
            return False
        
        # 超级管理员拥有所有权限
        if any(ur.role.code == RoleType.SUPER_ADMIN.value for ur in user.roles):
            return True
        
        # 检查每个角色的权限
        for user_role in user.roles:
            role = user_role.role
            if role.permissions and permission in role.permissions:
                return True
        
        return False
    
    def create_user(self, session: Session, username: str, password: str,
                    email: Optional[str] = None, role_codes: Optional[List[str]] = None) -> User:
        """
        创建新用户
        
        Args:
            session: 数据库会话
            username: 用户名
            password: 密码
            email: 邮箱
            role_codes: 角色代码列表
            
        Returns:
            User: 创建的用户对象
        """
        # 检查用户名是否已存在
        existing = session.query(User).filter(User.username == username).first()
        if existing:
            raise ValueError(f"用户名 '{username}' 已存在")
        
        # 创建用户
        user = User(
            username=username,
            email=email,
            is_active=True
        )
        user.set_password(password)
        session.add(user)
        session.flush()
        
        # 分配角色
        if role_codes:
            for role_code in role_codes:
                role = session.query(Role).filter(Role.code == role_code).first()
                if role:
                    user_role = UserRole(user_id=user.id, role_id=role.id)
                    session.add(user_role)
        
        session.commit()
        logger.info(f"创建用户: {username}")
        return user
    
    def update_user_roles(self, session: Session, user_id: int, role_codes: List[str]):
        """
        更新用户角色
        
        Args:
            session: 数据库会话
            user_id: 用户ID
            role_codes: 新的角色代码列表
        """
        user = session.query(User).filter(User.id == user_id).first()
        if not user:
            raise ValueError(f"用户 ID {user_id} 不存在")
        
        # 删除旧的角色关联
        session.query(UserRole).filter(UserRole.user_id == user_id).delete()
        
        # 添加新的角色关联
        for role_code in role_codes:
            role = session.query(Role).filter(Role.code == role_code).first()
            if role:
                user_role = UserRole(user_id=user_id, role_id=role.id)
                session.add(user_role)
        
        session.commit()
        logger.info(f"更新用户 {user.username} 的角色: {role_codes}")


class PermissionChecker:
    """
    权限检查器
    
    提供便捷的权限检查方法
    """
    
    # 权限层级映射（数字越大权限越高）
    ROLE_HIERARCHY = {
        RoleType.SUPER_ADMIN.value: 4,
        RoleType.ADMIN.value: 3,
        RoleType.OPERATOR.value: 2,
        RoleType.VIEWER.value: 1,
    }
    
    def __init__(self, auth_manager: AuthManager):
        self.auth_manager = auth_manager
    
    def require_login(self) -> User:
        """
        要求用户已登录
        
        Returns:
            User: 当前登录用户
            
        Raises:
            PermissionDeniedError: 用户未登录
        """
        user = self.auth_manager.get_current_user()
        if not user:
            raise PermissionDeniedError("请先登录")
        return user
    
    def require_role(self, role_code: str) -> User:
        """
        要求用户拥有指定角色
        
        Args:
            role_code: 角色代码
            
        Returns:
            User: 当前登录用户
            
        Raises:
            PermissionDeniedError: 权限不足
        """
        user = self.require_login()
        if not self.auth_manager.has_role(user, role_code):
            raise PermissionDeniedError(f"需要 '{role_code}' 角色权限")
        return user
    
    def require_min_role(self, min_role_code: str) -> User:
        """
        要求用户拥有至少指定级别的角色
        
        Args:
            min_role_code: 最低角色代码
            
        Returns:
            User: 当前登录用户
            
        Raises:
            PermissionDeniedError: 权限不足
        """
        user = self.require_login()
        
        # 获取用户最高角色级别
        user_max_level = 0
        for user_role in user.roles:
            level = self.ROLE_HIERARCHY.get(user_role.role.code, 0)
            if level > user_max_level:
                user_max_level = level
        
        # 超级管理员拥有所有权限
        if user_max_level >= self.ROLE_HIERARCHY.get(RoleType.SUPER_ADMIN.value, 0):
            return user
        
        min_level = self.ROLE_HIERARCHY.get(min_role_code, 0)
        if user_max_level < min_level:
            raise PermissionDeniedError(f"需要至少 '{min_role_code}' 级别权限")
        
        return user
    
    def require_permission(self, permission: str) -> User:
        """
        要求用户拥有指定权限
        
        Args:
            permission: 权限标识
            
        Returns:
            User: 当前登录用户
            
        Raises:
            PermissionDeniedError: 权限不足
        """
        user = self.require_login()
        if not self.auth_manager.has_permission(user, permission):
            raise PermissionDeniedError(f"需要 '{permission}' 权限")
        return user


def require_login(func: Callable) -> Callable:
    """
    登录要求装饰器
    
    用于装饰需要登录才能访问的函数
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        auth_manager = AuthManager()
        if not auth_manager.get_current_user():
            raise PermissionDeniedError("请先登录")
        return func(*args, **kwargs)
    return wrapper


def require_role(role_code: str) -> Callable:
    """
    角色要求装饰器工厂
    
    用于装饰需要特定角色才能访问的函数
    
    Args:
        role_code: 角色代码
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            auth_manager = AuthManager()
            user = auth_manager.get_current_user()
            if not user or not auth_manager.has_role(user, role_code):
                raise PermissionDeniedError(f"需要 '{role_code}' 角色权限")
            return func(*args, **kwargs)
        return wrapper
    return decorator


def require_min_role(min_role_code: str) -> Callable:
    """
    最低角色要求装饰器工厂
    
    用于装饰需要至少特定级别角色才能访问的函数
    
    Args:
        min_role_code: 最低角色代码
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            auth_manager = AuthManager()
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(min_role_code)
            return func(*args, **kwargs)
        return wrapper
    return decorator


# 全局认证管理器实例
_auth_manager: Optional[AuthManager] = None


def get_auth_manager() -> AuthManager:
    """
    获取全局认证管理器实例
    
    Returns:
        AuthManager: 认证管理器
    """
    global _auth_manager
    if _auth_manager is None:
        _auth_manager = AuthManager()
    return _auth_manager


def initialize_default_roles():
    """
    初始化默认角色
    
    在数据库中创建预定义的角色
    """
    default_roles = [
        {
            'name': '超级管理员',
            'code': RoleType.SUPER_ADMIN.value,
            'description': '拥有系统所有权限',
            'permissions': ['*']
        },
        {
            'name': '管理员',
            'code': RoleType.ADMIN.value,
            'description': '管理用户和任务配置',
            'permissions': [
                'user:read', 'user:create', 'user:update',
                'site:read', 'site:create', 'site:update', 'site:delete',
                'task:read', 'task:create', 'task:update', 'task:delete',
                'data:read', 'data:export'
            ]
        },
        {
            'name': '操作员',
            'code': RoleType.OPERATOR.value,
            'description': '执行爬取任务',
            'permissions': [
                'site:read',
                'task:read', 'task:create', 'task:start', 'task:pause',
                'data:read'
            ]
        },
        {
            'name': '查看者',
            'code': RoleType.VIEWER.value,
            'description': '仅查看数据',
            'permissions': [
                'site:read',
                'task:read',
                'data:read'
            ]
        }
    ]
    
    with get_session() as session:
        for role_data in default_roles:
            existing = session.query(Role).filter(Role.code == role_data['code']).first()
            if not existing:
                role = Role(
                    name=role_data['name'],
                    code=role_data['code'],
                    description=role_data['description'],
                    permissions=role_data['permissions']
                )
                session.add(role)
                logger.info(f"创建默认角色: {role_data['name']}")
        
        session.commit()


def initialize_super_admin():
    """
    初始化超级管理员账户
    
    使用配置中的用户名和密码创建超级管理员
    """
    with get_session() as session:
        # 检查是否已存在超级管理员
        super_admin_role = session.query(Role).filter(
            Role.code == RoleType.SUPER_ADMIN.value
        ).first()
        
        if not super_admin_role:
            logger.warning("超级管理员角色不存在，无法创建超级管理员账户")
            return
        
        # 检查是否已有用户拥有超级管理员角色
        existing_super_admin = session.query(User).join(UserRole).filter(
            UserRole.role_id == super_admin_role.id,
            User.is_deleted == False
        ).first()
        
        if existing_super_admin:
            logger.info("超级管理员账户已存在")
            return
        
        # 创建超级管理员
        auth_manager = AuthManager()
        try:
            user = auth_manager.create_user(
                session=session,
                username=settings.auth.super_admin_username,
                password=settings.auth.super_admin_password,
                email=settings.auth.super_admin_email,
                role_codes=[RoleType.SUPER_ADMIN.value]
            )
            logger.info(f"创建超级管理员账户: {user.username}")
        except ValueError as e:
            logger.warning(f"创建超级管理员账户失败: {e}")
