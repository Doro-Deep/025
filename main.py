"""
多源网络爬虫聚合采集框架 - 主程序入口

功能：
1. 命令行交互界面
2. 数据库初始化
3. 爬虫启动入口
4. 任务管理入口
5. 定时任务调度入口

用法：
    python main.py init              # 初始化数据库
    python main.py crawl <site_id>   # 爬取指定站点
    python main.py task list         # 列出任务
    python main.py scheduler start   # 启动定时任务调度器
    python main.py shell             # 进入交互模式

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
import os
import sys
from datetime import datetime
from typing import Optional, List, Dict, Any

# 将项目根目录添加到 Python 路径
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


def print_banner():
    """打印欢迎横幅"""
    banner = """
╔══════════════════════════════════════════════════════════════╗
║                                                                  ║
║    多源网络爬虫聚合采集框架 v1.0.0                               ║
║    Multi-Source Web Crawler Aggregation Framework              ║
║                                                                  ║
║    功能特性：                                                      ║
║    ✅ 多站点分布式爬取  ✅ 代理池轮换  ✅ 防封禁策略              ║
║    ✅ 数据清洗去重    ✅ 定时增量爬取  ✅ 入库持久化              ║
║    ✅ 爬取任务管理    ✅ 失败自动重跑  ✅ 权限分级管理              ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════╝
"""
    print(banner)


def cmd_init(args: List[str]):
    """
    初始化数据库命令
    
    Args:
        args: 命令参数
    """
    print("\n正在初始化数据库...")
    
    # 创建所有表
    init_db()
    print("✅ 数据库表创建完成")
    
    # 初始化默认角色
    initialize_default_roles()
    print("✅ 默认角色初始化完成")
    
    # 初始化超级管理员
    initialize_super_admin()
    print("✅ 超级管理员账户创建完成")
    
    print(f"\n数据库初始化完成！")
    print(f"数据库位置: {settings.database.sqlite_path}")
    print(f"默认管理员: {settings.auth.super_admin_username}")
    print(f"默认密码: {settings.auth.super_admin_password}")
    print("\n⚠️  请修改默认密码以确保安全！\n")


def cmd_login(args: List[str]):
    """
    登录命令
    
    Args:
        args: 命令参数
    """
    if len(args) < 2:
        username = input("用户名: ").strip()
        password = input("密码: ").strip()
    else:
        username = args[0]
        password = args[1]
    
    auth_manager = get_auth_manager()
    user = auth_manager.login(username, password)
    
    if user:
        print(f"\n✅ 登录成功！欢迎, {user.username}")
        print(f"角色: {', '.join(user.get_roles())}")
    else:
        print("\n❌ 登录失败：用户名或密码错误")


def cmd_logout(args: List[str]):
    """
    登出命令
    
    Args:
        args: 命令参数
    """
    auth_manager = get_auth_manager()
    auth_manager.logout()
    print("\n✅ 已登出")


async def cmd_crawl(args: List[str]):
    """
    爬取命令
    
    Args:
        args: 命令参数
    """
    if len(args) < 1:
        print("用法: crawl <site_id> [max_depth] [max_pages]")
        return
    
    try:
        site_id = int(args[0])
        max_depth = int(args[1]) if len(args) > 1 else None
        max_pages = int(args[2]) if len(args) > 2 else None
    except ValueError:
        print("错误: 参数必须是数字")
        return
    
    # 检查站点是否存在
    with get_session() as session:
        site = session.query(Site).filter(
            Site.id == site_id,
            Site.is_deleted == False
        ).first()
        
        if not site:
            print(f"错误: 站点 ID {site_id} 不存在")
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
    
    # 创建任务
    task_manager = get_task_manager()
    task = task_manager.create_task(
        site_id=site_id,
        name=f"手动爬取 - {site_name} - {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        max_depth=max_depth,
        max_pages=max_pages,
    )
    
    print(f"已创建任务: {task.name} (ID: {task.id})")
    
    # 启动任务
    try:
        result = await task_manager.start_task(task.id)
        print(f"\n✅ 任务执行完成")
        
        # 显示统计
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


def cmd_site(args: List[str]):
    """
    站点管理命令
    
    Args:
        args: 命令参数
    """
    if not args:
        # 列出所有站点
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
        # 添加站点
        if len(args) < 4:
            print("用法: site add <名称> <域名> <基础URL> <爬虫名称>")
            return
        
        name = args[1]
        domain = args[2]
        base_url = args[3]
        spider_name = args[4] if len(args) > 4 else 'generic_spider'
        
        with get_session() as session:
            # 检查域名是否已存在
            existing = session.query(Site).filter(Site.domain == domain).first()
            if existing:
                print(f"错误: 域名 {domain} 已存在")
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
        # 删除站点
        if len(args) < 2:
            print("用法: site delete <site_id>")
            return
        
        try:
            site_id = int(args[1])
        except ValueError:
            print("错误: 站点 ID 必须是数字")
            return
        
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                print(f"错误: 站点 ID {site_id} 不存在")
                return
            
            # 软删除
            site.is_deleted = True
            session.commit()
            
            print(f"\n✅ 站点已删除: {site.name}")
    
    elif sub_cmd == 'info':
        # 显示站点详情
        if len(args) < 2:
            print("用法: site info <site_id>")
            return
        
        try:
            site_id = int(args[1])
        except ValueError:
            print("错误: 站点 ID 必须是数字")
            return
        
        with get_session() as session:
            site = session.query(Site).filter(
                Site.id == site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                print(f"错误: 站点 ID {site_id} 不存在")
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


def cmd_task(args: List[str]):
    """
    任务管理命令
    
    Args:
        args: 命令参数
    """
    if not args:
        args = ['list']
    
    sub_cmd = args[0]
    task_manager = get_task_manager()
    
    if sub_cmd == 'list':
        # 列出任务
        limit = int(args[1]) if len(args) > 1 else 20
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
        
        # 显示运行中的任务
        running = task_manager.get_running_tasks()
        if running:
            print(f"\n运行中的任务: {running}")
    
    elif sub_cmd == 'info':
        # 任务详情
        if len(args) < 2:
            print("用法: task info <task_id>")
            return
        
        try:
            task_id = int(args[1])
        except ValueError:
            print("错误: 任务 ID 必须是数字")
            return
        
        task = task_manager.get_task(task_id)
        if not task:
            print(f"错误: 任务 ID {task_id} 不存在")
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
        # 取消任务
        if len(args) < 2:
            print("用法: task cancel <task_id>")
            return
        
        try:
            task_id = int(args[1])
        except ValueError:
            print("错误: 任务 ID 必须是数字")
            return
        
        if task_manager.cancel_task(task_id):
            print(f"\n✅ 任务 {task_id} 已取消")
        else:
            print(f"\n❌ 任务 {task_id} 取消失败")
    
    elif sub_cmd == 'delete':
        # 删除任务
        if len(args) < 2:
            print("用法: task delete <task_id>")
            return
        
        try:
            task_id = int(args[1])
        except ValueError:
            print("错误: 任务 ID 必须是数字")
            return
        
        if task_manager.delete_task(task_id):
            print(f"\n✅ 任务 {task_id} 已删除")
        else:
            print(f"\n❌ 任务 {task_id} 删除失败")


def cmd_proxy(args: List[str]):
    """
    代理管理命令
    
    Args:
        args: 命令参数
    """
    proxy_manager = get_proxy_manager()
    
    if not args:
        # 显示代理统计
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
        # 添加代理
        if len(args) < 3:
            print("用法: proxy add <ip> <port> [type] [username] [password]")
            return
        
        ip = args[1]
        port = int(args[2])
        proxy_type = args[3] if len(args) > 3 else 'http'
        username = args[4] if len(args) > 4 else None
        password = args[5] if len(args) > 5 else None
        
        if proxy_manager.add_proxy_manually(ip, port, proxy_type, username, password):
            print(f"\n✅ 代理已添加: {ip}:{port}")
        else:
            print(f"\n❌ 代理添加失败")
    
    elif sub_cmd == 'list':
        # 列出代理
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


def cmd_scheduler(args: List[str]):
    """
    定时任务调度器命令
    
    Args:
        args: 命令参数
    """
    scheduler_manager = get_scheduler_manager()
    
    if not args:
        # 显示调度器状态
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
        # 启动调度器
        if scheduler_manager.is_running():
            print("\n⚠️  调度器已在运行中")
        else:
            scheduler_manager.start()
            print("\n✅ 定时任务调度器已启动")
    
    elif sub_cmd == 'stop':
        # 停止调度器
        if not scheduler_manager.is_running():
            print("\n⚠️  调度器未运行")
        else:
            scheduler_manager.shutdown()
            print("\n✅ 定时任务调度器已停止")
    
    elif sub_cmd == 'schedule':
        # 为站点添加定时任务
        if len(args) < 3:
            print("用法: scheduler schedule <site_id> <type> <value>")
            print("  type: interval 或 cron")
            print("  value: 间隔分钟数 或 Cron 表达式(分 时 日 月 周)")
            return
        
        try:
            site_id = int(args[1])
            schedule_type = args[2]
            
            if schedule_type not in ['interval', 'cron']:
                print("错误: type 必须是 'interval' 或 'cron'")
                return
            
            with get_session() as session:
                site = session.query(Site).filter(
                    Site.id == site_id,
                    Site.is_deleted == False
                ).first()
                
                if not site:
                    print(f"错误: 站点 ID {site_id} 不存在")
                    return
                
                site.schedule_type = schedule_type
                
                if schedule_type == 'interval':
                    if len(args) < 4:
                        print("用法: scheduler schedule <site_id> interval <minutes>")
                        return
                    site.schedule_interval = int(args[3])
                    site.schedule_cron = None
                else:  # cron
                    if len(args) < 8:
                        print("用法: scheduler schedule <site_id> cron <分> <时> <日> <月> <周>")
                        return
                    cron_parts = args[3:8]
                    site.schedule_cron = ' '.join(cron_parts)
                    site.schedule_interval = None
                
                session.commit()
                
                # 更新调度器
                scheduler_manager.update_site_schedule(site_id)
                
                print(f"\n✅ 已为站点 {site.name} 设置定时任务")
                if schedule_type == 'interval':
                    print(f"   执行间隔: {site.schedule_interval} 分钟")
                else:
                    print(f"   Cron 表达式: {site.schedule_cron}")
        
        except ValueError as e:
            print(f"错误: {e}")
    
    elif sub_cmd == 'unschedule':
        # 移除站点定时任务
        if len(args) < 2:
            print("用法: scheduler unschedule <site_id>")
            return
        
        try:
            site_id = int(args[1])
            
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
        
        except ValueError:
            print("错误: 站点 ID 必须是数字")


def cmd_stats(args: List[str]):
    """
    统计信息命令
    
    Args:
        args: 命令参数
    """
    task_manager = get_task_manager()
    stats = task_manager.get_overall_stats()
    
    print("\n📊 系统统计:")
    print("-" * 50)
    
    # 任务状态统计
    status_counts = stats.get('task_status_counts', {})
    print("\n任务状态分布:")
    for status, count in status_counts.items():
        if count > 0:
            print(f"  {status}: {count}")
    
    print(f"\n总记录数: {stats.get('total_records', 0)}")
    print(f"待重跑失败任务: {stats.get('pending_failed_tasks', 0)}")
    print(f"运行中任务: {stats.get('running_tasks', 0)}")
    print("-" * 50)


def show_help():
    """显示帮助信息"""
    help_text = """
可用命令:

初始化:
  init              初始化数据库和默认数据

用户认证:
  login [user] [pw] 登录系统
  logout            登出系统

爬取操作:
  crawl <site_id> [depth] [pages]  爬取指定站点

站点管理:
  site              列出所有站点
  site add <名称> <域名> <URL> <爬虫>  添加站点
  site delete <id>  删除站点
  site info <id>    显示站点详情

任务管理:
  task              列出任务
  task info <id>    显示任务详情
  task cancel <id>  取消任务
  task delete <id>  删除任务

代理管理:
  proxy             显示代理统计
  proxy list        列出所有代理
  proxy add <ip> <port> [type] [user] [pw]  添加代理

定时任务:
  scheduler         显示调度器状态
  scheduler start   启动调度器
  scheduler stop    停止调度器
  scheduler schedule <site_id> interval <分钟>  设置间隔执行
  scheduler schedule <site_id> cron <分 时 日 月 周>  设置Cron执行
  scheduler unschedule <site_id>  移除定时任务

其他:
  stats             显示系统统计
  help              显示此帮助信息
  exit              退出程序
"""
    print(help_text)


async def cmd_shell():
    """
    交互模式
    """
    print("\n进入交互模式，输入 'help' 查看可用命令，输入 'exit' 退出")
    print("=" * 60)
    
    while True:
        try:
            line = input("\ncrawler> ").strip()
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
                print(f"未知命令: {cmd}，输入 'help' 查看可用命令")
        
        except KeyboardInterrupt:
            print("\n\n按 Ctrl+D 或输入 'exit' 退出")
        
        except Exception as e:
            print(f"错误: {e}")
            logger.error(f"交互模式错误: {e}", exc_info=True)


async def main():
    """
    主函数
    """
    print_banner()
    
    # 解析命令行参数
    args = sys.argv[1:]
    
    if not args:
        # 没有参数，进入交互模式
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
        print(f"未知命令: {cmd}")
        show_help()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n程序已终止")
    except Exception as e:
        print(f"\n程序错误: {e}")
        logger.error(f"程序错误: {e}", exc_info=True)
