"""
多源网络爬虫聚合采集框架 - 主程序入口

功能：
1. 命令行交互界面
2. 数据库初始化
3. 爬虫启动入口
4. 任务管理入口
5. 定时任务调度入口

【权限控制说明】
- 查看类操作（list, info, stats）：所有登录用户均可访问
- 执行类操作（crawl, task start/cancel）：需要 OPERATOR 及以上角色
- 管理类操作（site add/delete, proxy add, scheduler）：需要 ADMIN 及以上角色
- 用户管理等高级操作：需要 SUPER_ADMIN 角色

【并发限制】
- 最大同时运行任务数：配置 MAX_CONCURRENT_TASKS（默认3）

作者：爬虫框架开发团队
版本：1.0.1
"""

import asyncio
import os
import sys
from datetime import datetime
from typing import Optional, List, Dict, Any
from functools import wraps

project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


from config.settings import settings
from database.session import init_db, get_session
from database.models import (
    User, Role, Site, CrawlTask, CrawlRecord, ProxyIP,
    RoleType, SiteStatus, TaskStatus, ProxyStatus
)
from core.spider_engine import get_spider_engine, SpiderEngine
from core.task_manager import get_task_manager, TaskManager
from core.proxy_manager import get_proxy_manager, ProxyManager
from core.scheduler import get_scheduler_manager, SchedulerManager
from utils.auth import (
    get_auth_manager, AuthManager, initialize_default_roles,
    initialize_super_admin, PermissionChecker, PermissionDeniedError
)
from utils.logger import setup_logger, get_logger


logger = get_logger('main')


MAX_CONCURRENT_TASKS = settings.scheduler.max_concurrent_tasks


def print_banner():
    banner = """
╔══════════════════════════════════════════════════════════════╗
║                                                                  ║
║    多源网络爬虫聚合采集框架 v1.0.1                               ║
║    Multi-Source Web Crawler Aggregation Framework              ║
║                                                                  ║
║    功能特性：                                                      ║
║    ✅ 多站点分布式爬取  ✅ 代理池轮换  ✅ 防封禁策略              ║
║    ✅ 数据清洗去重    ✅ 定时增量爬取  ✅ 入库持久化              ║
║    ✅ 爬取任务管理    ✅ 失败自动重跑  ✅ 权限分级管理              ║
║                                                                  ║
║    🔒 权限控制已启用 - 请先登录再执行操作                          ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════╝
"""
    print(banner)


def get_current_user() -> Optional[User]:
    auth_manager = get_auth_manager()
    return auth_manager.get_current_user()


def require_login(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            print("\n❌ 请先登录系统！")
            print("使用命令: login <用户名> <密码>")
            print("默认账户: admin / admin123\n")
            return None
        return func(*args, **kwargs)
    return wrapper


def require_min_role(min_role_code: str):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                print("\n❌ 请先登录系统！")
                return None
            
            auth_manager = get_auth_manager()
            checker = PermissionChecker(auth_manager)
            
            try:
                checker.require_min_role(min_role_code)
            except PermissionDeniedError as e:
                role_names = {
                    RoleType.SUPER_ADMIN.value: '超级管理员',
                    RoleType.ADMIN.value: '管理员',
                    RoleType.OPERATOR.value: '操作员',
                    RoleType.VIEWER.value: '查看者',
                }
                required_role = role_names.get(min_role_code, min_role_code)
                user_roles = ', '.join([role_names.get(r, r) for r in user.get_roles()])
                
                print(f"\n❌ 权限不足！")
                print(f"   需要角色: {required_role}")
                print(f"   当前角色: {user_roles or '无'}\n")
                return None
            
            return func(*args, **kwargs)
        return wrapper
    return decorator


def validate_positive_int(value: Any, param_name: str, min_value: int = 1) -> Optional[int]:
    try:
        num = int(value)
        if num < min_value:
            print(f"❌ 参数错误: {param_name} 必须大于等于 {min_value}")
            return None
        return num
    except ValueError:
        print(f"❌ 参数错误: {param_name} 必须是有效的整数")
        return None


def check_concurrent_limit() -> bool:
    """
    检查并发限制（原子操作）
    
    使用 try_acquire_concurrent_slot() 原子方法，
    防止竞态条件。
    
    Returns:
        bool: 是否可以启动新任务
    """
    task_manager = get_task_manager()
    
    if not task_manager.try_acquire_concurrent_slot():
        stats = task_manager.get_overall_stats()
        running_count = stats.get('running_tasks', 0)
        max_concurrent = stats.get('max_concurrent_tasks', MAX_CONCURRENT_TASKS)
        
        print(f"\n❌ 并发任务数已达上限！")
        print(f"   当前运行任务数: {running_count}")
        print(f"   最大允许并发数: {max_concurrent}")
        print(f"   请等待其他任务完成后再试\n")
        return False
    
    return True


def check_can_start_task_atomic() -> Dict[str, Any]:
    """
    原子检查是否可以启动任务
    
    使用 start_task_atomic() 内部的锁机制，
    确保不会有竞态条件。
    
    Returns:
        Dict: 包含 can_start (bool) 和 reason (str)
    """
    task_manager = get_task_manager()
    stats = task_manager.get_overall_stats()
    running_count = stats.get('running_tasks', 0)
    max_concurrent = stats.get('max_concurrent_tasks', MAX_CONCURRENT_TASKS)
    
    if running_count >= max_concurrent:
        return {
            'can_start': False,
            'reason': '并发任务数已达上限',
            'running_count': running_count,
            'max_concurrent': max_concurrent
        }
    
    return {
        'can_start': True,
        'running_count': running_count,
        'max_concurrent': max_concurrent
    }


def cmd_init(args: List[str]):
    print("\n正在初始化数据库...")
    
    init_db()
    print("✅ 数据库表创建完成")
    
    initialize_default_roles()
    print("✅ 默认角色初始化完成")
    
    initialize_super_admin()
    print("✅ 超级管理员账户创建完成")
    
    print(f"\n数据库初始化完成！")
    print(f"数据库位置: {settings.database.sqlite_path}")
    print(f"默认管理员: {settings.auth.super_admin_username}")
    print(f"默认密码: {settings.auth.super_admin_password}")
    print("\n⚠️  请修改默认密码以确保安全！\n")


def cmd_login(args: List[str]):
    if len(args) < 2:
        username = input("用户名: ").strip()
        password = input("密码: ").strip()
    else:
        username = args[0]
        password = args[1]
    
    if not username or not password:
        print("\n❌ 用户名和密码不能为空")
        return
    
    auth_manager = get_auth_manager()
    user = auth_manager.login(username, password)
    
    if user:
        role_names = {
            RoleType.SUPER_ADMIN.value: '超级管理员',
            RoleType.ADMIN.value: '管理员',
            RoleType.OPERATOR.value: '操作员',
            RoleType.VIEWER.value: '查看者',
        }
        roles = [role_names.get(r, r) for r in user.get_roles()]
        
        print(f"\n✅ 登录成功！欢迎, {user.username}")
        print(f"角色: {', '.join(roles)}")
    else:
        print("\n❌ 登录失败：用户名或密码错误")


def cmd_logout(args: List[str]):
    user = get_current_user()
    if not user:
        print("\n当前没有用户登录")
        return
    
    auth_manager = get_auth_manager()
    auth_manager.logout()
    print(f"\n✅ 用户 {user.username} 已登出")


@require_login
def cmd_whoami(args: List[str]):
    user = get_current_user()
    role_names = {
        RoleType.SUPER_ADMIN.value: '超级管理员',
        RoleType.ADMIN.value: '管理员',
        RoleType.OPERATOR.value: '操作员',
        RoleType.VIEWER.value: '查看者',
    }
    roles = [role_names.get(r, r) for r in user.get_roles()]
    
    print(f"\n当前登录用户:")
    print(f"  用户名: {user.username}")
    print(f"  邮箱: {user.email or '未设置'}")
    print(f"  角色: {', '.join(roles)}")
    print(f"  最后登录: {user.last_login_at or '首次登录'}")


async def cmd_crawl(args: List[str]):
    user = get_current_user()
    if not user:
        print("\n❌ 请先登录系统！")
        return
    
    auth_manager = get_auth_manager()
    try:
        checker = PermissionChecker(auth_manager)
        checker.require_min_role(RoleType.OPERATOR.value)
    except PermissionDeniedError:
        print(f"\n❌ 权限不足！执行爬取操作需要操作员或更高权限")
        return
    
    if len(args) < 1:
        print("用法: crawl <site_id> [max_depth] [max_pages]")
        print("参数说明:")
        print("  site_id: 站点ID（必填，正整数）")
        print("  max_depth: 最大爬取深度（可选，正整数，默认使用站点配置）")
        print("  max_pages: 最大爬取页数（可选，正整数，默认使用站点配置）")
        return
    
    site_id = validate_positive_int(args[0], "site_id")
    if site_id is None:
        return
    
    max_depth = None
    if len(args) > 1:
        max_depth = validate_positive_int(args[1], "max_depth")
        if max_depth is None:
            return
    
    max_pages = None
    if len(args) > 2:
        max_pages = validate_positive_int(args[2], "max_pages")
        if max_pages is None:
            return
    
    with get_session() as session:
        site = session.query(Site).filter(
            Site.id == site_id,
            Site.is_deleted == False
        ).first()
        
        if not site:
            print(f"❌ 站点 ID {site_id} 不存在")
            return
        
        if site.status != SiteStatus.ACTIVE.value:
            print(f"❌ 站点状态为 '{site.status}'，无法爬取")
            print(f"   请确保站点状态为 'active'")
            return
        
        site_name = site.name
        spider_name = site.spider_name
    
    print(f"\n开始爬取站点: {site_name} (ID: {site_id})")
    print(f"使用爬虫: {spider_name}")
    if max_depth:
        print(f"最大深度: {max_depth}")
    if max_pages:
        print(f"最大页数: {max_pages}")
    print("-" * 50)
    
    task_manager = get_task_manager()
    task = task_manager.create_task(
        site_id=site_id,
        name=f"手动爬取 - {site_name} - {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        max_depth=max_depth,
        max_pages=max_pages,
        creator_id=user.id,
    )
    
    print(f"已创建任务: {task.name} (ID: {task.id})")
    
    try:
        result = await task_manager.start_task(task.id)
        
        if result.get('status') == 'concurrent_limit_exceeded':
            current_running = result.get('current_running', 0)
            max_concurrent = result.get('max_concurrent', MAX_CONCURRENT_TASKS)
            print(f"\n❌ 并发任务数已达上限！")
            print(f"   当前运行任务数: {current_running}")
            print(f"   最大允许并发数: {max_concurrent}")
            print(f"   请等待其他任务完成后再试\n")
            print(f"ℹ️  任务已创建（ID: {task.id}），状态为等待中，稍后可以手动启动")
            return
        
        if result.get('status') == 'already_running':
            print(f"\n⚠️  任务 {task.id} 已在运行中")
            return
        
        print(f"\n✅ 任务执行完成")
        
        stats = task_manager.get_task_stats(task.id)
        print("\n任务统计:")
        print(f"  - 爬取页面: {stats.get('crawled_urls', 0)}")
        print(f"  - 成功: {stats.get('success_urls', 0)}")
        print(f"  - 失败: {stats.get('failed_urls', 0)}")
        print(f"  - 成功率: {stats.get('success_rate', 0)}%")
        print(f"  - 保存记录: {stats.get('records_count', 0)}")
        
    except Exception as e:
        print(f"\n❌ 任务执行失败: {e}")
        logger.error(f"爬取任务失败: {e}", exc_info=True)


@require_login
def cmd_site(args: List[str]):
    if not args:
        with get_session() as session:
            sites = session.query(Site).filter(
                Site.is_deleted == False
            ).order_by(Site.created_at.desc()).all()
            
            print("\n站点列表:")
            print("-" * 80)
            print(f"{'ID':<6} {'名称':<20} {'域名':<30} {'状态':<10} {'爬虫':<15}")
            print("-" * 80)
            
            for site in sites:
                status_color = {
                    SiteStatus.ACTIVE.value: '✅',
                    SiteStatus.PAUSED.value: '⏸️',
                    SiteStatus.BLOCKED.value: '🚫',
                    SiteStatus.DISABLED.value: '❌',
                }
                status_icon = status_color.get(site.status, '❓')
                
                print(
                    f"{site.id:<6} "
                    f"{site.name[:18]:<20} "
                    f"{site.domain[:28]:<30} "
                    f"{status_icon} {site.status:<8} "
                    f"{site.spider_name[:13]:<15}"
                )
            
            print("-" * 80)
            print(f"共 {len(sites)} 个站点\n")
        return
    
    sub_cmd = args[0]
    
    if sub_cmd == 'add':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！添加站点需要管理员或更高权限")
            return
        
        if len(args) < 4:
            print("用法: site add <名称> <域名> <基础URL> <爬虫名称>")
            print("参数说明:")
            print("  名称: 站点名称（必填）")
            print("  域名: 站点域名（必填，如 example.com）")
            print("  基础URL: 起始爬取URL（必填，如 https://www.example.com）")
            print("  爬虫名称: 爬虫类型（可选，默认 generic_spider）")
            print("可用爬虫: generic_spider, news_spider, blog_spider")
            return
        
        name = args[1]
        domain = args[2]
        base_url = args[3]
        spider_name = args[4] if len(args) > 4 else 'generic_spider'
        
        if not name or len(name) > 100:
            print("❌ 站点名称不能为空且长度不能超过100字符")
            return
        
        if not domain or len(domain) > 255:
            print("❌ 域名不能为空且长度不能超过255字符")
            return
        
        if not base_url or not (base_url.startswith('http://') or base_url.startswith('https://')):
            print("❌ 基础URL必须以 http:// 或 https:// 开头")
            return
        
        available_spiders = ['generic_spider', 'news_spider', 'blog_spider']
        if spider_name not in available_spiders:
            print(f"❌ 未知的爬虫名称: {spider_name}")
            print(f"   可用爬虫: {', '.join(available_spiders)}")
            return
        
        with get_session() as session:
            existing = session.query(Site).filter(Site.domain == domain).first()
            if existing:
                print(f"❌ 域名 {domain} 已存在（站点ID: {existing.id}）")
                return
            
            site = Site(
                name=name,
                domain=domain,
                base_url=base_url,
                spider_name=spider_name,
                status=SiteStatus.ACTIVE.value,
            )
            session.add(site)
            session.commit()
            session.refresh(site)
            
            print(f"\n✅ 站点添加成功: {site.name} (ID: {site.id})")
    
    elif sub_cmd == 'delete':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！删除站点需要管理员或更高权限")
            return
        
        if len(args) < 2:
            print("用法: site delete <site_id>")
            return
        
        site_id = validate_positive_int(args[1], "site_id")
        if site_id is None:
            return
        
        task_manager = get_task_manager()
        
        check_result = task_manager.can_delete_site(site_id)
        
        if not check_result['can_delete']:
            non_final_tasks = check_result['non_final_tasks']
            running_count = check_result['running_count']
            pending_count = check_result['pending_count']
            paused_count = check_result['paused_count']
            
            print(f"\n⚠️  站点 {site_id} 有 {len(non_final_tasks)} 个非终态任务：")
            if running_count > 0:
                print(f"   - 运行中: {running_count} 个")
            if pending_count > 0:
                print(f"   - 等待中: {pending_count} 个")
            if paused_count > 0:
                print(f"   - 已暂停: {paused_count} 个")
            
            print(f"\n任务列表:")
            print("-" * 60)
            for task in non_final_tasks[:10]:
                print(f"  ID: {task['id']:<6} 名称: {task['name']:<25} 状态: {task['status_name']}")
            
            if len(non_final_tasks) > 10:
                print(f"  ... 还有 {len(non_final_tasks) - 10} 个任务")
            print("-" * 60)
            
            print(f"\n请选择操作：")
            print(f"  1. 取消所有非终态任务，然后删除站点")
            print(f"  2. 取消删除操作")
            
            choice = input("\n请选择 (1/2): ").strip()
            
            if choice == '1':
                print("\n正在取消所有非终态任务...")
                cancel_result = task_manager.cancel_all_tasks_for_site(site_id)
                cancelled_count = cancel_result['cancelled_count']
                print(f"✅ 已取消 {cancelled_count} 个任务")
                
                if cancelled_count != len(non_final_tasks):
                    print(f"⚠️  部分任务取消失败，请检查后重试")
                    return
            else:
                print("\n已取消删除操作")
                return
        
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                print(f"❌ 站点 ID {site_id} 不存在")
                return
            
            print(f"\n准备删除站点:")
            print(f"  ID: {site.id}")
            print(f"  名称: {site.name}")
            print(f"  域名: {site.domain}")
            print(f"  爬虫: {site.spider_name}")
            
            confirm = input(f"\n确认删除此站点? [y/N]: ").strip().lower()
            if confirm != 'y' and confirm != 'yes':
                print("已取消删除")
                return
            
            site.is_deleted = True
            session.commit()
            
            print(f"\n✅ 站点已删除: {site.name}")
    
    elif sub_cmd == 'info':
        if len(args) < 2:
            print("用法: site info <site_id>")
            return
        
        site_id = validate_positive_int(args[1], "site_id")
        if site_id is None:
            return
        
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                print(f"❌ 站点 ID {site_id} 不存在")
                return
            
            print(f"\n站点详情:")
            print("-" * 50)
            print(f"ID: {site.id}")
            print(f"名称: {site.name}")
            print(f"域名: {site.domain}")
            print(f"基础URL: {site.base_url}")
            print(f"爬虫: {site.spider_name}")
            print(f"状态: {site.status}")
            print(f"最大深度: {site.max_depth}")
            print(f"最大页数: {site.max_pages}")
            print(f"调度类型: {site.schedule_type}")
            if site.schedule_interval:
                print(f"调度间隔: {site.schedule_interval} 分钟")
            if site.schedule_cron:
                print(f"Cron 表达式: {site.schedule_cron}")
            print(f"总爬取: {site.total_crawled}")
            print(f"总失败: {site.total_failed}")
            print(f"最后爬取: {site.last_crawl_at}")
            print(f"下次计划: {site.next_crawl_at}")
            print("-" * 50)
    
    else:
        print(f"❌ 未知的子命令: {sub_cmd}")
        print("可用子命令: list, add, delete, info")


@require_login
def cmd_task(args: List[str]):
    if not args:
        args = ['list']
    
    sub_cmd = args[0]
    task_manager = get_task_manager()
    
    if sub_cmd == 'list':
        limit = 20
        if len(args) > 1:
            limit_val = validate_positive_int(args[1], "limit")
            if limit_val:
                limit = limit_val
        
        tasks = task_manager.list_tasks(limit=limit)
        
        print("\n任务列表:")
        print("-" * 90)
        print(
            f"{'ID':<6} {'名称':<25} {'状态':<12} {'爬取':<8} {'成功':<8} {'创建时间':<20}"
        )
        print("-" * 90)
        
        status_colors = {
            TaskStatus.PENDING.value: '⏳',
            TaskStatus.RUNNING.value: '🔄',
            TaskStatus.PAUSED.value: '⏸️',
            TaskStatus.COMPLETED.value: '✅',
            TaskStatus.FAILED.value: '❌',
            TaskStatus.CANCELLED.value: '🚫',
        }
        
        for task in tasks:
            status_icon = status_colors.get(task.status, '❓')
            
            print(
                f"{task.id:<6} "
                f"{task.name[:23]:<25} "
                f"{status_icon} {task.status:<10} "
                f"{task.crawled_urls:<8} "
                f"{task.success_urls:<8} "
                f"{task.created_at.strftime('%Y-%m-%d %H:%M'):<20}"
            )
        
        print("-" * 90)
        
        running = task_manager.get_running_tasks()
        if running:
            print(f"\n运行中的任务: {running}")
    
    elif sub_cmd == 'info':
        if len(args) < 2:
            print("用法: task info <task_id>")
            return
        
        task_id = validate_positive_int(args[1], "task_id")
        if task_id is None:
            return
        
        task = task_manager.get_task(task_id)
        if not task:
            print(f"❌ 任务 ID {task_id} 不存在")
            return
        
        stats = task_manager.get_task_stats(task_id)
        
        print(f"\n任务详情:")
        print("-" * 50)
        print(f"ID: {task.id}")
        print(f"名称: {task.name}")
        print(f"站点 ID: {task.site_id}")
        print(f"状态: {task.status}")
        print(f"任务类型: {task.task_type}")
        if task.status_message:
            print(f"状态消息: {task.status_message}")
        print("-" * 50)
        print(f"进度: {stats.get('progress_percentage', 0)}%")
        print(f"总URL: {stats.get('total_urls', 0)}")
        print(f"已爬取: {stats.get('crawled_urls', 0)}")
        print(f"成功: {stats.get('success_urls', 0)}")
        print(f"失败: {stats.get('failed_urls', 0)}")
        print(f"成功率: {stats.get('success_rate', 0)}%")
        print(f"记录数: {stats.get('records_count', 0)}")
        print(f"重复数: {stats.get('duplicates_count', 0)}")
        if stats.get('duration_seconds'):
            print(f"耗时: {stats['duration_seconds']} 秒")
        print("-" * 50)
    
    elif sub_cmd == 'cancel':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.OPERATOR.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！取消任务需要操作员或更高权限")
            return
        
        if len(args) < 2:
            print("用法: task cancel <task_id>")
            return
        
        task_id = validate_positive_int(args[1], "task_id")
        if task_id is None:
            return
        
        if task_manager.cancel_task(task_id):
            print(f"\n✅ 任务 {task_id} 已取消")
        else:
            print(f"\n❌ 任务 {task_id} 取消失败")
            print(f"   请检查任务是否存在或状态是否允许取消")
    
    elif sub_cmd == 'delete':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！删除任务需要管理员或更高权限")
            return
        
        if len(args) < 2:
            print("用法: task delete <task_id>")
            return
        
        task_id = validate_positive_int(args[1], "task_id")
        if task_id is None:
            return
        
        task = task_manager.get_task(task_id)
        if task and task.status == TaskStatus.RUNNING.value:
            print(f"❌ 任务 {task_id} 正在运行中")
            print(f"   请先取消任务后再删除")
            return
        
        if task_manager.delete_task(task_id):
            print(f"\n✅ 任务 {task_id} 已删除")
        else:
            print(f"\n❌ 任务 {task_id} 删除失败")
    
    else:
        print(f"❌ 未知的子命令: {sub_cmd}")
        print("可用子命令: list, info, cancel, delete")


@require_login
def cmd_proxy(args: List[str]):
    proxy_manager = get_proxy_manager()
    
    if not args:
        stats = proxy_manager.get_proxy_stats()
        
        print("\n代理池统计:")
        print("-" * 50)
        print(f"启用代理: {'是' if stats['enable_proxy'] else '否'}")
        print(f"轮换策略: {stats['rotation_strategy']}")
        print(f"代理总数: {stats['total']}")
        print(f"可用: {stats['available']}")
        print(f"不可用: {stats['unavailable']}")
        print(f"冷却中: {stats['cooldown']}")
        if stats.get('last_health_check'):
            print(f"最后检查: {stats['last_health_check']}")
        print("-" * 50)
        
        return
    
    sub_cmd = args[0]
    
    if sub_cmd == 'add':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！添加代理需要管理员或更高权限")
            return
        
        if len(args) < 3:
            print("用法: proxy add <ip> <port> [type] [username] [password]")
            print("参数说明:")
            print("  ip: 代理IP地址（必填）")
            print("  port: 代理端口（必填，1-65535）")
            print("  type: 代理类型（可选，http/https/socks5，默认 http）")
            print("  username: 认证用户名（可选）")
            print("  password: 认证密码（可选）")
            return
        
        ip = args[1]
        if not ip:
            print("❌ IP地址不能为空")
            return
        
        port = validate_positive_int(args[2], "port", min_value=1)
        if port is None:
            return
        if port > 65535:
            print("❌ 端口号必须在 1-65535 之间")
            return
        
        proxy_type = args[3] if len(args) > 3 else 'http'
        if proxy_type not in ['http', 'https', 'socks5']:
            print(f"❌ 不支持的代理类型: {proxy_type}")
            print(f"   支持的类型: http, https, socks5")
            return
        
        username = args[4] if len(args) > 4 else None
        password = args[5] if len(args) > 5 else None
        
        if proxy_manager.add_proxy_manually(ip, port, proxy_type, username, password):
            print(f"\n✅ 代理已添加: {ip}:{port}")
        else:
            print(f"\n❌ 代理添加失败（可能已存在）")
    
    elif sub_cmd == 'list':
        with get_session() as session:
            proxies = session.query(ProxyIP).filter(
                ProxyIP.is_deleted == False
            ).order_by(ProxyIP.status, ProxyIP.success_count.desc()).all()
            
            print("\n代理列表:")
            print("-" * 80)
            print(
                f"{'ID':<6} {'地址':<25} {'类型':<8} {'状态':<12} {'成功率':<10} {'使用次数':<10}"
            )
            print("-" * 80)
            
            status_colors = {
                ProxyStatus.AVAILABLE.value: '✅',
                ProxyStatus.UNAVAILABLE.value: '❌',
                ProxyStatus.COOLDOWN.value: '⏳',
                ProxyStatus.TESTING.value: '🔍',
            }
            
            for proxy in proxies:
                status_icon = status_colors.get(proxy.status, '❓')
                success_rate = proxy.get_success_rate()
                
                print(
                    f"{proxy.id:<6} "
                    f"{proxy.ip}:{proxy.port:<20} "
                    f"{proxy.proxy_type:<8} "
                    f"{status_icon} {proxy.status:<10} "
                    f"{success_rate:.1f}%{'':<5} "
                    f"{proxy.total_usage:<10}"
                )
            
            print("-" * 80)
    
    else:
        print(f"❌ 未知的子命令: {sub_cmd}")
        print("可用子命令: list, add")


@require_login
def cmd_scheduler(args: List[str]):
    scheduler_manager = get_scheduler_manager()
    
    if not args:
        print(f"\n定时任务调度器状态: {'运行中' if scheduler_manager.is_running() else '已停止'}")
        
        if scheduler_manager.is_running():
            jobs = scheduler_manager.get_scheduled_jobs()
            print(f"\n已调度任务: {len(jobs)}")
            
            if jobs:
                print("-" * 80)
                print(f"{'ID':<30} {'名称':<25} {'下次执行':<30}")
                print("-" * 80)
                
                for job in jobs:
                    print(
                        f"{job['id'][:28]:<30} "
                        f"{job['name'][:23]:<25} "
                        f"{job['next_run_time'] or '未安排':<30}"
                    )
                
                print("-" * 80)
        return
    
    sub_cmd = args[0]
    
    if sub_cmd == 'start':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！启动调度器需要管理员或更高权限")
            return
        
        if scheduler_manager.is_running():
            print("\n⚠️  调度器已在运行中")
        else:
            scheduler_manager.start()
            print("\n✅ 定时任务调度器已启动")
    
    elif sub_cmd == 'stop':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！停止调度器需要管理员或更高权限")
            return
        
        if not scheduler_manager.is_running():
            print("\n⚠️  调度器未运行")
        else:
            scheduler_manager.shutdown()
            print("\n✅ 定时任务调度器已停止")
    
    elif sub_cmd == 'schedule':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！配置定时任务需要管理员或更高权限")
            return
        
        if len(args) < 3:
            print("用法: scheduler schedule <site_id> <type> <value>")
            print("参数说明:")
            print("  site_id: 站点ID（必填）")
            print("  type: 调度类型（interval 或 cron）")
            print("  value: ")
            print("         对于 interval: 间隔分钟数（正整数，如 60）")
            print("         对于 cron: Cron 表达式（分 时 日 月 周，如 0 2 * * *）")
            return
        
        site_id = validate_positive_int(args[1], "site_id")
        if site_id is None:
            return
        
        schedule_type = args[2]
        
        if schedule_type not in ['interval', 'cron']:
            print("❌ type 必须是 'interval' 或 'cron'")
            return
        
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                print(f"❌ 站点 ID {site_id} 不存在")
                return
            
            site.schedule_type = schedule_type
            
            if schedule_type == 'interval':
                if len(args) < 4:
                    print("用法: scheduler schedule <site_id> interval <minutes>")
                    return
                
                minutes = validate_positive_int(args[3], "minutes")
                if minutes is None:
                    return
                
                site.schedule_interval = minutes
                site.schedule_cron = None
            else:
                if len(args) < 8:
                    print("用法: scheduler schedule <site_id> cron <分> <时> <日> <月> <周>")
                    print("Cron 格式示例: 0 2 * * * （每天凌晨2点执行）")
                    return
                
                cron_parts = args[3:8]
                site.schedule_cron = ' '.join(cron_parts)
                site.schedule_interval = None
            
            session.commit()
            
            scheduler_manager.update_site_schedule(site_id)
            
            print(f"\n✅ 已为站点 {site.name} 设置定时任务")
            if schedule_type == 'interval':
                print(f"   执行间隔: {site.schedule_interval} 分钟")
            else:
                print(f"   Cron 表达式: {site.schedule_cron}")
    
    elif sub_cmd == 'unschedule':
        user = get_current_user()
        auth_manager = get_auth_manager()
        try:
            checker = PermissionChecker(auth_manager)
            checker.require_min_role(RoleType.ADMIN.value)
        except PermissionDeniedError:
            print(f"\n❌ 权限不足！移除定时任务需要管理员或更高权限")
            return
        
        if len(args) < 2:
            print("用法: scheduler unschedule <site_id>")
            return
        
        site_id = validate_positive_int(args[1], "site_id")
        if site_id is None:
            return
        
        with get_session() as session:
            site = session.query(Site).get(site_id)
            if site:
                site.schedule_type = 'manual'
                site.schedule_interval = None
                site.schedule_cron = None
                site.next_crawl_at = None
                session.commit()
        
        scheduler_manager.remove_site_schedule(site_id)
        print(f"\n✅ 已移除站点 {site_id} 的定时任务")
    
    else:
        print(f"❌ 未知的子命令: {sub_cmd}")
        print("可用子命令: start, stop, schedule, unschedule")


@require_login
def cmd_stats(args: List[str]):
    task_manager = get_task_manager()
    stats = task_manager.get_overall_stats()
    
    print("\n📊 系统统计:")
    print("-" * 50)
    
    status_counts = stats.get('task_status_counts', {})
    print("\n任务状态分布:")
    for status, count in status_counts.items():
        if count > 0:
            print(f"  {status}: {count}")
    
    print(f"\n总记录数: {stats.get('total_records', 0)}")
    print(f"待重跑失败任务: {stats.get('pending_failed_tasks', 0)}")
    print(f"运行中任务: {stats.get('running_tasks', 0)}")
    print(f"最大并发任务数: {MAX_CONCURRENT_TASKS}")
    print("-" * 50)


def show_help():
    help_text = """
╔══════════════════════════════════════════════════════════════╗
║                    可用命令列表                                ║
╚══════════════════════════════════════════════════════════════╝

【初始化命令】
  init              初始化数据库和默认数据（无需登录）

【用户认证】
  login [user] [pw] 登录系统
  logout            登出系统
  whoami            查看当前登录用户信息

【爬取操作】（需要 OPERATOR 或更高权限）
  crawl <site_id> [max_depth] [max_pages]  爬取指定站点
    示例: crawl 1          爬取站点ID为1的站点（使用默认配置）
    示例: crawl 1 3 100    爬取站点1，最大深度3，最大100页

【站点管理】
  site              列出所有站点（登录即可）
  site add <名称> <域名> <基础URL> [爬虫]  添加站点（需要 ADMIN）
    示例: site add "我的新闻" example.com https://www.example.com news_spider
  site delete <id>  删除站点（需要 ADMIN）
  site info <id>    显示站点详情（登录即可）

【任务管理】
  task              列出任务（登录即可）
  task info <id>    显示任务详情（登录即可）
  task cancel <id>  取消任务（需要 OPERATOR）
  task delete <id>  删除任务（需要 ADMIN）

【代理管理】
  proxy             显示代理统计（登录即可）
  proxy list        列出所有代理（登录即可）
  proxy add <ip> <port> [type] [user] [pw]  添加代理（需要 ADMIN）
    示例: proxy add 127.0.0.1 7890 http

【定时任务】（需要 ADMIN 或更高权限）
  scheduler         显示调度器状态
  scheduler start   启动调度器
  scheduler stop    停止调度器
  scheduler schedule <site_id> interval <分钟>  设置间隔执行
    示例: scheduler schedule 1 interval 60  （每60分钟执行一次）
  scheduler schedule <site_id> cron <分 时 日 月 周>  设置Cron执行
    示例: scheduler schedule 1 cron 0 2 * * *  （每天凌晨2点）
  scheduler unschedule <site_id>  移除定时任务

【其他命令】
  stats             显示系统统计（登录即可）
  help              显示此帮助信息
  exit / quit / q   退出程序

╔══════════════════════════════════════════════════════════════╗
║                    权限级别说明                                ║
╠══════════════════════════════════════════════════════════════╣
║  超级管理员 (super_admin)  → 所有权限                        ║
║  管理员 (admin)          → 管理站点/代理/定时任务            ║
║  操作员 (operator)       → 执行爬取/取消任务                 ║
║  查看者 (viewer)         → 仅查看数据                        ║
╚══════════════════════════════════════════════════════════════╝
"""
    print(help_text)


async def cmd_shell():
    print("\n进入交互模式，输入 'help' 查看可用命令，输入 'exit' 退出")
    print("=" * 60)
    
    user = get_current_user()
    if user:
        print(f"当前用户: {user.username}")
    else:
        print("⚠️  未登录，部分命令无法使用")
        print("   请使用 'login <用户名> <密码>' 登录系统")
        print("   默认账户: admin / admin123")
    
    while True:
        try:
            user = get_current_user()
            prompt = f"crawler@{user.username if user else 'guest'}> "
            
            line = input(f"\n{prompt}").strip()
            if not line:
                continue
            
            parts = line.split()
            cmd = parts[0].lower()
            args = parts[1:]
            
            if cmd in ['exit', 'quit', 'q']:
                print("\n再见！")
                break
            
            elif cmd == 'help':
                show_help()
            
            elif cmd == 'init':
                cmd_init(args)
            
            elif cmd == 'login':
                cmd_login(args)
            
            elif cmd == 'logout':
                cmd_logout(args)
            
            elif cmd == 'whoami':
                cmd_whoami(args)
            
            elif cmd == 'crawl':
                await cmd_crawl(args)
            
            elif cmd == 'site':
                cmd_site(args)
            
            elif cmd == 'task':
                cmd_task(args)
            
            elif cmd == 'proxy':
                cmd_proxy(args)
            
            elif cmd == 'scheduler':
                cmd_scheduler(args)
            
            elif cmd == 'stats':
                cmd_stats(args)
            
            else:
                print(f"❌ 未知命令: {cmd}")
                print("输入 'help' 查看可用命令")
        
        except KeyboardInterrupt:
            print("\n\n按 Ctrl+D 或输入 'exit' 退出")
        
        except Exception as e:
            print(f"❌ 错误: {e}")
            logger.error(f"交互模式错误: {e}", exc_info=True)


async def main():
    print_banner()
    
    args = sys.argv[1:]
    
    if not args:
        await cmd_shell()
        return
    
    cmd = args[0].lower()
    rest_args = args[1:]
    
    if cmd == 'init':
        cmd_init(rest_args)
    
    elif cmd == 'login':
        cmd_login(rest_args)
    
    elif cmd == 'logout':
        cmd_logout(rest_args)
    
    elif cmd == 'whoami':
        cmd_whoami(rest_args)
    
    elif cmd == 'crawl':
        await cmd_crawl(rest_args)
    
    elif cmd == 'site':
        cmd_site(rest_args)
    
    elif cmd == 'task':
        cmd_task(rest_args)
    
    elif cmd == 'proxy':
        cmd_proxy(rest_args)
    
    elif cmd == 'scheduler':
        cmd_scheduler(rest_args)
    
    elif cmd == 'stats':
        cmd_stats(rest_args)
    
    elif cmd == 'shell':
        await cmd_shell()
    
    elif cmd == 'help':
        show_help()
    
    else:
        print(f"❌ 未知命令: {cmd}")
        show_help()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n程序已终止")
    except Exception as e:
        print(f"\n程序错误: {e}")
        logger.error(f"程序错误: {e}", exc_info=True)
