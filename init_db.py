#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
多源网络爬虫聚合采集框架 - 数据库初始化脚本

功能：
1. 创建所有数据库表
2. 初始化默认角色
3. 创建超级管理员账户
4. 添加示例站点配置

【修复说明】
- 修复了 `--drop` 后表重建的问题
- 改进了示例数据去重判断逻辑
- 确保日志初始化在配置完全加载之后
- 修复了 `--no-admin` 与 `--demo` 的逻辑冲突

作者：爬虫框架开发团队
版本：1.0.1
"""

import argparse
import os
import sys
from datetime import datetime

project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


from config.settings import settings
from database.session import init_db, drop_all_tables, get_session, engine, Base
from database.models import (
    User, Role, UserRole, Site, CrawlTask, CrawlRecord,
    ProxyIP, DeduplicationRecord, FailedTask,
    RoleType, SiteStatus, TaskStatus, ProxyStatus
)
from utils.auth import initialize_default_roles, initialize_super_admin
from utils.logger import setup_logger, get_logger


logger = None


def print_header():
    """打印头部信息"""
    header = """
╔══════════════════════════════════════════════════════════════╗
║                                                                  ║
║        多源网络爬虫聚合采集框架 - 数据库初始化脚本                 ║
║        Multi-Source Web Crawler - Database Initializer          ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════╝
"""
    print(header)


def verify_table_creation() -> bool:
    """
    验证表是否正确创建
    
    Returns:
        bool: 所有必要的表是否都已创建
    """
    try:
        from sqlalchemy import inspect
        
        inspector = inspect(engine)
        existing_tables = inspector.get_table_names()
        expected_tables = list(Base.metadata.tables.keys())
        
        missing_tables = []
        for table in expected_tables:
            if table not in existing_tables:
                missing_tables.append(table)
        
        if missing_tables:
            logger.error(f"以下表未创建成功: {missing_tables}")
            return False
        
        logger.info(f"✅ 验证通过，共 {len(expected_tables)} 个表已创建")
        return True
        
    except Exception as e:
        logger.error(f"验证表创建失败: {e}")
        return False


def safe_drop_and_recreate():
    """
    安全地删除并重建所有表
    
    解决外键约束导致删除失败的问题
    """
    global logger
    
    print("\n⚠️  警告！即将删除所有数据表！")
    print("   此操作不可逆，所有数据将被永久删除！")
    
    confirm = input("\n   请输入 'YES' 确认删除: ").strip()
    
    if confirm != 'YES':
        print("\n❌ 已取消删除操作")
        sys.exit(0)
    
    print("\n正在删除所有表...")
    
    try:
        if settings.database.db_type == 'sqlite':
            logger.info("检测到 SQLite，直接删除数据库文件")
            db_path = settings.database.sqlite_path
            if os.path.exists(db_path):
                os.remove(db_path)
                logger.info(f"已删除数据库文件: {db_path}")
            else:
                logger.info("数据库文件不存在，无需删除")
        else:
            logger.info("开始删除表（处理外键约束）")
            try:
                drop_all_tables()
            except Exception as e:
                logger.warning(f"首次删除失败，尝试强制删除: {e}")
                with engine.connect() as conn:
                    if settings.database.db_type == 'mysql':
                        conn.exec_driver_sql("SET FOREIGN_KEY_CHECKS=0")
                        drop_all_tables()
                        conn.exec_driver_sql("SET FOREIGN_KEY_CHECKS=1")
                    elif settings.database.db_type == 'postgresql':
                        conn.exec_driver_sql("SET CONSTRAINTS ALL DEFERRED")
                        drop_all_tables()
                    else:
                        drop_all_tables()
                    conn.commit()
        
        print("✅ 所有表已删除")
        
        print("\n正在重新创建表...")
        init_db()
        
        if verify_table_creation():
            print("✅ 表重建成功")
        else:
            print("❌ 表重建验证失败")
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"删除表失败: {e}", exc_info=True)
        print(f"\n❌ 删除表失败: {e}")
        sys.exit(1)


def create_database():
    """创建数据库表"""
    print("\n[1/4] 创建数据库表...")
    
    try:
        init_db()
        
        from database.session import engine
        from database.models import Base
        from sqlalchemy import inspect
        
        inspector = inspect(engine)
        existing_tables = inspector.get_table_names()
        expected_tables = list(Base.metadata.tables.keys())
        
        # 检查是否有表未创建
        missing_tables = [t for t in expected_tables if t not in existing_tables]
        
        if missing_tables:
            logger.warning(f"以下表未创建: {missing_tables}，尝试重新创建...")
            Base.metadata.create_all(bind=engine)
            
            # 再次验证
            inspector = inspect(engine)
            existing_tables = inspector.get_table_names()
            missing_tables = [t for t in expected_tables if t not in existing_tables]
            
            if missing_tables:
                logger.error(f"以下表仍然无法创建: {missing_tables}")
                raise RuntimeError(f"表创建失败: {missing_tables}")
        
        print(f"✅ 成功创建 {len(expected_tables)} 个数据表")
        
        tables = list(Base.metadata.tables.keys())
        print(f"   表列表: {', '.join(tables)}")
        
        if verify_table_creation():
            print("✅ 表验证通过")
        else:
            raise RuntimeError("表验证失败")
            
    except Exception as e:
        logger.error(f"创建数据库表失败: {e}", exc_info=True)
        print(f"\n❌ 创建数据库表失败: {e}")
        sys.exit(1)


def init_roles():
    """初始化默认角色"""
    print("\n[2/4] 初始化默认角色...")
    
    try:
        initialize_default_roles()
        
        with get_session() as session:
            roles = session.query(Role).all()
            print(f"✅ 成功创建 {len(roles)} 个默认角色")
            
            for role in roles:
                print(f"   - {role.name} ({role.code}): {role.description}")
                
    except Exception as e:
        logger.error(f"初始化角色失败: {e}", exc_info=True)
        print(f"\n❌ 初始化角色失败: {e}")
        sys.exit(1)


def init_admin():
    """初始化超级管理员账户"""
    print("\n[3/4] 创建超级管理员账户...")
    
    try:
        initialize_super_admin()
        
        with get_session() as session:
            super_admin_role = session.query(Role).filter(
                Role.code == RoleType.SUPER_ADMIN.value
            ).first()
            
            if super_admin_role:
                admin_users = session.query(User).join(UserRole).filter(
                    UserRole.role_id == super_admin_role.id,
                    User.is_deleted == False
                ).all()
                
                if admin_users:
                    for user in admin_users:
                        print(f"✅ 超级管理员账户创建成功")
                        print(f"   - 用户名: {user.username}")
                        print(f"   - 邮箱: {user.email or '未设置'}")
                        print(f"\n⚠️  请在首次登录后修改默认密码！")
                else:
                    print("⚠️  未找到超级管理员账户")
            else:
                print("⚠️  未找到超级管理员角色")
                
    except Exception as e:
        logger.error(f"创建管理员账户失败: {e}", exc_info=True)
        print(f"\n❌ 创建管理员账户失败: {e}")
        sys.exit(1)


def add_demo_data():
    """添加示例数据"""
    print("\n[4/4] 添加示例数据...")
    
    try:
        with get_session() as session:
            demo_sites = [
                {
                    'name': '示例新闻站点',
                    'domain': 'example.com',
                    'base_url': 'https://www.example.com',
                    'spider_name': 'news_spider',
                    'description': '这是一个示例新闻站点配置，用于演示新闻爬虫功能',
                    'max_depth': 3,
                    'max_pages': 100,
                },
                {
                    'name': '示例博客站点',
                    'domain': 'blog.example.com',
                    'base_url': 'https://blog.example.com',
                    'spider_name': 'blog_spider',
                    'description': '这是一个示例博客站点配置，用于演示博客爬虫功能',
                    'max_depth': 2,
                    'max_pages': 50,
                },
            ]
            
            added_count = 0
            skipped_count = 0
            
            for site_data in demo_sites:
                existing = session.query(Site).filter(
                    Site.domain == site_data['domain'],
                    Site.is_deleted == False
                ).first()
                
                if existing:
                    print(f"   ⏭️  站点已存在，跳过: {site_data['domain']}")
                    print(f"      - 现有站点: ID={existing.id}, 名称={existing.name}")
                    print(f"      - 提示: 如果需要添加相同域名的不同站点，请先删除或标记旧站点为已删除")
                    skipped_count += 1
                    continue
                
                site = Site(
                    name=site_data['name'],
                    domain=site_data['domain'],
                    base_url=site_data['base_url'],
                    spider_name=site_data['spider_name'],
                    description=site_data['description'],
                    max_depth=site_data['max_depth'],
                    max_pages=site_data['max_pages'],
                    status=SiteStatus.ACTIVE.value,
                    schedule_type='manual',
                )
                session.add(site)
                added_count += 1
                print(f"   ✅ 添加示例站点: {site_data['name']} (ID 将在提交后分配)")
            
            session.commit()
            
            # 重新查询以获取实际 ID
            if added_count > 0:
                added_sites = session.query(Site).filter(
                    Site.is_deleted == False
                ).order_by(Site.id.desc()).limit(added_count).all()
                
                print(f"\n✅ 成功添加 {added_count} 个示例站点")
                for site in reversed(added_sites):
                    print(f"   - ID={site.id}: {site.name} ({site.domain})")
            else:
                print(f"\nℹ️  示例数据已存在，无需添加")
            
            if skipped_count > 0:
                print(f"\nℹ️  跳过了 {skipped_count} 个已存在的站点")
                
    except Exception as e:
        logger.error(f"添加示例数据失败: {e}", exc_info=True)
        print(f"\n❌ 添加示例数据失败: {e}")
        sys.exit(1)


def check_no_admin_demo_conflict(no_admin: bool, demo: bool) -> bool:
    """
    检查 --no-admin 和 --demo 的逻辑冲突
    
    Args:
        no_admin: 是否使用 --no-admin 参数
        demo: 是否使用 --demo 参数
        
    Returns:
        bool: 是否可以继续执行
    """
    if no_admin and demo:
        print("\n" + "=" * 60)
        print("⚠️  逻辑冲突检测！")
        print("=" * 60)
        print("\n您同时使用了 --no-admin 和 --demo 参数，")
        print("这会导致以下问题：")
        print("  1. 示例数据会被添加到数据库")
        print("  2. 但没有管理员账户，您无法登录查看这些数据")
        print("\n解决方案：")
        print("  方案A: 移除 --no-admin，同时创建管理员和示例数据")
        print("  方案B: 移除 --demo，只初始化基础结构")
        print("  方案C: 继续执行，但您需要手动创建管理员账户")
        
        choice = input("\n请选择方案 (A/B/C): ").strip().upper()
        
        if choice == 'A':
            print("\n已选择方案A：将创建管理员账户")
            return True  # 返回 True，让调用方忽略 --no-admin
        elif choice == 'B':
            print("\n已选择方案B：将跳过示例数据")
            return 'skip_demo'
        elif choice == 'C':
            print("\n已选择方案C：继续执行（不推荐）")
            print("⚠️  警告：您将需要手动创建管理员账户才能使用示例数据")
            confirm = input("确认继续？(y/N): ").strip().lower()
            if confirm == 'y':
                return 'continue'
            else:
                print("\n已取消")
                sys.exit(0)
        else:
            print("\n无效选择，已取消")
            sys.exit(0)
    
    return 'continue'


def main():
    """主函数"""
    global logger
    
    parser = argparse.ArgumentParser(
        description='多源网络爬虫聚合采集框架 - 数据库初始化脚本',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
示例用法:
  python init_db.py                    # 基础初始化（表 + 角色 + 管理员）
  python init_db.py --demo             # 初始化并添加示例数据
  python init_db.py --drop             # 完全重置数据库（慎用！）
  python init_db.py --drop --demo      # 完全重置并添加示例数据
  python init_db.py --no-admin         # 不创建默认管理员（高级用法）

注意事项:
  - --drop 会删除所有数据！请谨慎使用
  - --no-admin 和 --demo 同时使用会有逻辑冲突
        '''
    )
    
    parser.add_argument(
        '--drop',
        action='store_true',
        help='删除所有表后重新初始化（慎用！此操作不可逆）'
    )
    
    parser.add_argument(
        '--demo',
        action='store_true',
        help='添加示例数据（示例站点配置）'
    )
    
    parser.add_argument(
        '--no-admin',
        action='store_true',
        help='不创建默认管理员账户（高级用法，不推荐）'
    )
    
    parser.add_argument(
        '--force',
        action='store_true',
        help='强制执行某些操作（跳过确认提示）'
    )
    
    args = parser.parse_args()
    
    print_header()
    
    print(f"数据库类型: {settings.database.db_type}")
    if settings.database.db_type == 'sqlite':
        print(f"数据库路径: {settings.database.sqlite_path}")
    else:
        print(f"数据库主机: {settings.database.mysql_host if settings.database.db_type == 'mysql' else settings.database.pg_host}")
    
    print(f"当前时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # 检查逻辑冲突
    conflict_result = check_no_admin_demo_conflict(args.no_admin, args.demo)
    
    # 处理冲突结果
    create_admin_flag = not args.no_admin
    add_demo_flag = args.demo
    
    if conflict_result == True:
        # 用户选择了方案A：忽略 --no-admin
        create_admin_flag = True
        print("\nℹ️  已调整：将创建管理员账户")
    elif conflict_result == 'skip_demo':
        # 用户选择了方案B：跳过 --demo
        add_demo_flag = False
        print("\nℹ️  已调整：将跳过示例数据")
    
    # 初始化日志（确保在配置加载后）
    setup_logger('init_db')
    logger = get_logger('init_db')
    logger.info("数据库初始化脚本启动")
    logger.info(f"参数: drop={args.drop}, demo={add_demo_flag}, no_admin={not create_admin_flag}")
    
    # 删除表（如果需要）
    if args.drop:
        safe_drop_and_recreate()
    else:
        # 创建数据库表
        create_database()
    
    # 初始化角色
    init_roles()
    
    # 创建管理员账户
    if create_admin_flag:
        init_admin()
    else:
        print("\n[3/4] 跳过创建管理员账户")
        print("ℹ️  已使用 --no-admin 参数，跳过管理员创建")
        print("⚠️  警告：您需要手动创建管理员账户才能使用系统")
        logger.warning("已跳过管理员账户创建")
    
    # 添加示例数据
    if add_demo_flag:
        add_demo_data()
    else:
        if args.demo and conflict_result == 'skip_demo':
            print("\n[4/4] 跳过示例数据（用户选择）")
        else:
            print("\n[4/4] 跳过示例数据（未使用 --demo 参数）")
            print("ℹ️  如果需要示例数据，请使用 --demo 参数重新运行")
    
    # 完成信息
    print("\n" + "=" * 60)
    print("✅ 数据库初始化完成！")
    print("=" * 60)
    
    # 显示后续操作指南
    print(f"""
下一步操作：

1. 启动交互模式：
   python main.py shell
""")
    
    if create_admin_flag:
        print(f"""2. 登录系统：
   crawler> login admin admin123
""")
    else:
        print(f"""2. ⚠️  您需要手动创建管理员账户
   建议使用 --demo 而不是 --no-admin 重新初始化
""")
    
    if add_demo_flag:
        print(f"""3. 查看示例站点：
   crawler> site

4. 开始爬取（需要先添加实际可访问的站点）：
   crawler> site add "你的站点" domain.com https://domain.com generic_spider
   crawler> crawl 1
""")
    else:
        print(f"""3. 添加站点：
   crawler> site add "你的站点" domain.com https://domain.com generic_spider

4. 开始爬取：
   crawler> crawl 1
""")
    
    print(f"""5. 查看任务状态：
   crawler> task list

6. 查看系统统计：
   crawler> stats
""")
    
    print("=" * 60)
    print(f"项目目录: {project_root}")
    print("=" * 60)
    
    logger.info("数据库初始化完成")


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n❌ 操作已取消")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ 初始化失败: {e}")
        if logger:
            logger.error(f"初始化失败: {e}", exc_info=True)
        else:
            print(f"错误详情: {e}")
        sys.exit(1)
