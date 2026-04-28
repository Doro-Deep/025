#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
多源网络爬虫聚合采集框架 - 数据库初始化脚本

功能：
1. 创建所有数据库表
2. 初始化默认角色
3. 创建超级管理员账户
4. 添加示例站点配置

用法：
    python init_db.py          # 初始化数据库
    python init_db.py --demo   # 初始化并添加示例数据
    python init_db.py --drop   # 删除所有表后重新初始化（慎用！）

作者：爬虫框架开发团队
版本：1.0.0
"""

import argparse
import os
import sys
from datetime import datetime

# 将项目根目录添加到 Python 路径
project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


from config.settings import settings
from database.session import init_db, drop_all_tables, get_session
from database.models import (
    User, Role, UserRole, Site, CrawlTask, CrawlRecord,
    ProxyIP, DeduplicationRecord, FailedTask,
    RoleType, SiteStatus, TaskStatus, ProxyStatus
)
from utils.auth import initialize_default_roles, initialize_super_admin
from utils.logger import setup_logger, get_logger


# 设置日志
setup_logger('init_db')
logger = get_logger('init_db')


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


def create_database():
    """创建数据库表"""
    print("\n[1/4] 创建数据库表...")
    
    init_db()
    
    # 验证表是否创建成功
    from database.session import engine
    from database.models import Base
    
    table_count = len(Base.metadata.tables)
    print(f"✅ 成功创建 {table_count} 个数据表")
    
    # 列出所有表
    tables = list(Base.metadata.tables.keys())
    print(f"   表列表: {', '.join(tables)}")


def init_roles():
    """初始化默认角色"""
    print("\n[2/4] 初始化默认角色...")
    
    initialize_default_roles()
    
    with get_session() as session:
        roles = session.query(Role).all()
        print(f"✅ 成功创建 {len(roles)} 个默认角色")
        
        for role in roles:
            print(f"   - {role.name} ({role.code}): {role.description}")


def init_admin():
    """初始化超级管理员账户"""
    print("\n[3/4] 创建超级管理员账户...")
    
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
            
            for user in admin_users:
                print(f"✅ 超级管理员账户创建成功")
                print(f"   - 用户名: {user.username}")
                print(f"   - 邮箱: {user.email or '未设置'}")
                print(f"\n⚠️  请在首次登录后修改默认密码！")


def add_demo_data():
    """添加示例数据"""
    print("\n[4/4] 添加示例数据...")
    
    with get_session() as session:
        # 添加示例站点
        demo_sites = [
            {
                'name': '示例新闻站点',
                'domain': 'example.com',
                'base_url': 'https://www.example.com',
                'spider_name': 'news_spider',
                'description': '这是一个示例新闻站点配置',
                'max_depth': 3,
                'max_pages': 100,
            },
            {
                'name': '示例博客站点',
                'domain': 'blog.example.com',
                'base_url': 'https://blog.example.com',
                'spider_name': 'blog_spider',
                'description': '这是一个示例博客站点配置',
                'max_depth': 2,
                'max_pages': 50,
            },
        ]
        
        added_count = 0
        for site_data in demo_sites:
            # 检查是否已存在
            existing = session.query(Site).filter(
                Site.domain == site_data['domain']
            ).first()
            
            if existing:
                print(f"   ⏭️  站点已存在，跳过: {site_data['domain']}")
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
            print(f"   ✅ 添加示例站点: {site_data['name']}")
        
        session.commit()
        
        if added_count > 0:
            print(f"\n✅ 成功添加 {added_count} 个示例站点")
        else:
            print(f"\nℹ️  示例数据已存在，无需添加")


def drop_database():
    """删除所有表"""
    print("\n⚠️  警告！即将删除所有数据表！")
    print("   此操作不可逆，所有数据将被永久删除！")
    
    confirm = input("\n   请输入 'YES' 确认删除: ").strip()
    
    if confirm != 'YES':
        print("\n❌ 已取消删除操作")
        sys.exit(0)
    
    print("\n正在删除所有表...")
    drop_all_tables()
    print("✅ 所有表已删除")


def main():
    """主函数"""
    parser = argparse.ArgumentParser(
        description='多源网络爬虫聚合采集框架 - 数据库初始化脚本',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
示例用法:
  python init_db.py              # 初始化数据库
  python init_db.py --demo       # 初始化并添加示例数据
  python init_db.py --drop       # 删除所有表后重新初始化
        '''
    )
    
    parser.add_argument(
        '--drop',
        action='store_true',
        help='删除所有表后重新初始化（慎用！）'
    )
    
    parser.add_argument(
        '--demo',
        action='store_true',
        help='添加示例数据'
    )
    
    parser.add_argument(
        '--no-admin',
        action='store_true',
        help='不创建默认管理员账户'
    )
    
    args = parser.parse_args()
    
    print_header()
    
    # 显示当前配置
    print(f"数据库类型: {settings.database.db_type}")
    if settings.database.db_type == 'sqlite':
        print(f"数据库路径: {settings.database.sqlite_path}")
    else:
        print(f"数据库主机: {settings.database.mysql_host if settings.database.db_type == 'mysql' else settings.database.pg_host}")
    
    # 删除表（如果需要）
    if args.drop:
        drop_database()
    
    # 创建数据库表
    create_database()
    
    # 初始化角色
    init_roles()
    
    # 创建管理员账户
    if not args.no_admin:
        init_admin()
    
    # 添加示例数据
    if args.demo:
        add_demo_data()
    
    # 完成信息
    print("\n" + "=" * 60)
    print("✅ 数据库初始化完成！")
    print("=" * 60)
    
    print(f"""
下一步操作：

1. 启动交互模式：
   python main.py shell

2. 登录系统：
   crawler> login admin admin123

3. 添加站点（或使用示例数据）：
   crawler> site add "我的站点" example.com https://www.example.com generic_spider

4. 开始爬取：
   crawler> crawl 1

5. 查看任务状态：
   crawler> task list

""")
    
    print("=" * 60)
    print(f"项目目录: {project_root}")
    print("=" * 60)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n❌ 操作已取消")
        sys.exit(1)
    except Exception as e:
        print(f"\n❌ 初始化失败: {e}")
        logger.error(f"初始化失败: {e}", exc_info=True)
        sys.exit(1)
