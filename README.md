# 多源网络爬虫聚合采集框架

> Multi-Source Web Crawler Aggregation Framework

一个功能完整的 Python 网络爬虫框架，支持多站点分布式爬取、代理轮换、防封禁策略、数据清洗去重、定时增量爬取等功能。

---

## ✨ 功能特性

| 功能模块 | 描述 |
|---------|------|
| 🔄 **多站点分布式爬取** | 支持同时配置多个站点，独立调度管理 |
| 🌐 **代理池轮换** | 支持 HTTP/HTTPS/SOCKS5 代理，自动健康检查和轮换 |
| 🛡️ **防封禁策略** | User-Agent 轮换、随机延迟、自动降速、封禁检测 |
| 🧹 **数据清洗去重** | HTML 清理、内容标准化、URL/内容指纹去重 |
| ⏰ **定时增量爬取** | 支持 Cron 表达式和间隔调度，自动增量更新 |
| 💾 **入库持久化** | 支持 SQLite/MySQL/PostgreSQL，批量插入优化 |
| 📋 **任务管理** | 任务创建、暂停、取消、进度跟踪、状态管理 |
| 🔄 **失败自动重跑** | 失败任务自动记录，支持手动/自动重试 |
| 👥 **权限分级管理** | 超级管理员/管理员/操作员/查看者四级权限 |

---

## 📁 项目结构

```
multi_source_crawler/
├── config/                 # 配置模块
│   ├── __init__.py
│   └── settings.py         # 核心配置（数据库、爬虫、代理等）
├── core/                   # 核心模块
│   ├── __init__.py
│   ├── proxy_manager.py    # 代理池管理
│   ├── request_scheduler.py # 请求调度器（异步HTTP、重试）
│   ├── spider_engine.py    # 爬虫引擎核心
│   ├── data_processor.py   # 数据处理（清洗、去重、持久化）
│   ├── task_manager.py     # 任务管理
│   └── scheduler.py        # 定时任务调度
├── database/               # 数据库模块
│   ├── __init__.py
│   ├── session.py          # 数据库会话管理
│   └── models.py           # ORM 模型定义
├── spiders/                # 爬虫实现
│   ├── __init__.py
│   ├── news_spider.py      # 新闻网站爬虫
│   └── blog_spider.py      # 博客网站爬虫
├── utils/                  # 工具模块
│   ├── __init__.py
│   ├── logger.py           # 日志管理
│   ├── helpers.py          # 通用工具函数
│   └── auth.py             # 权限管理
├── data/                   # 数据目录（SQLite 数据库）
├── logs/                   # 日志目录
├── main.py                 # 主程序入口
├── init_db.py              # 数据库初始化脚本
├── requirements.txt        # Python 依赖
├── .env.example            # 环境变量示例
└── README.md               # 项目说明文档
```

---

## 🚀 快速开始

### 1. 环境准备

#### 系统要求
- Python 3.8+
- pip 或 conda

#### 安装依赖

```bash
# 克隆项目（如果适用）
# git clone <repository_url>
# cd multi_source_crawler

# 创建虚拟环境（推荐）
python -m venv venv

# 激活虚拟环境
# Windows:
venv\Scripts\activate
# Linux/Mac:
source venv/bin/activate

# 安装依赖
pip install -r requirements.txt
```

### 2. 配置环境变量

```bash
# 复制环境变量示例文件
copy .env.example .env   # Windows
# cp .env.example .env   # Linux/Mac

# 编辑 .env 文件，根据需要修改配置
# 默认使用 SQLite，无需额外配置
```

### 3. 初始化数据库

```bash
# 基础初始化（创建表、角色、管理员）
python init_db.py

# 初始化并添加示例数据
python init_db.py --demo

# 完全重置（删除所有表后重新初始化，慎用！）
python init_db.py --drop
```

初始化完成后，会创建：
- 所有数据库表
- 4 个默认角色（超级管理员、管理员、操作员、查看者）
- 一个超级管理员账户（默认：`admin` / `admin123`）

### 4. 启动爬虫

#### 方式一：交互模式（推荐）

```bash
python main.py shell
```

进入交互模式后：

```
# 1. 登录
crawler> login admin admin123

# 2. 查看可用命令
crawler> help

# 3. 查看站点列表
crawler> site

# 4. 添加新站点
crawler> site add "示例新闻" example.com https://www.example.com news_spider

# 5. 开始爬取（站点 ID 为 1）
crawler> crawl 1

# 6. 查看任务状态
crawler> task list

# 7. 查看任务详情
crawler> task info 1

# 8. 退出
crawler> exit
```

#### 方式二：命令行直接执行

```bash
# 初始化数据库
python main.py init

# 登录
python main.py login admin admin123

# 爬取站点 ID 为 1 的站点
python main.py crawl 1

# 列出任务
python main.py task list

# 查看统计
python main.py stats
```

---

## 📊 数据库设计

### 核心数据表

| 表名 | 说明 |
|------|------|
| `users` | 用户表 |
| `roles` | 角色表 |
| `user_roles` | 用户-角色关联表 |
| `sites` | 站点配置表 |
| `crawl_tasks` | 爬取任务表 |
| `crawl_records` | 爬取记录表 |
| `proxy_ips` | 代理IP表 |
| `deduplication_records` | 去重记录表 |
| `failed_tasks` | 失败任务表 |

### ER 关系图

```
users ────< user_roles >──── roles
  │
  │ (creator_id)
  └───< crawl_tasks
           │
           │ (site_id)
           ├─── sites
           │
           │ (task_id)
           ├─── crawl_records
           │         │
           │         │ (url_fingerprint)
           │         └─── deduplication_records
           │
           │ (crawl_task_id)
           └─── failed_tasks

proxy_ips (独立表，存储代理池)
```

---

## 🔧 配置说明

### 数据库配置

默认使用 SQLite，如需使用 MySQL 或 PostgreSQL，修改 `.env` 文件：

```env
# MySQL
DB_TYPE=mysql
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=your_password
MYSQL_DATABASE=crawler_db

# PostgreSQL
DB_TYPE=postgresql
PG_HOST=localhost
PG_PORT=5432
PG_USER=postgres
PG_PASSWORD=your_password
PG_DATABASE=crawler_db
```

### 代理配置

如需启用代理池：

```env
ENABLE_PROXY=true

# 从 API 获取代理
PROXY_SOURCE=api
PROXY_API_URL=http://your-proxy-api.com/get?count=10

# 或从文件读取代理（每行一个）
# PROXY_SOURCE=file
# PROXY_FILE_PATH=./proxies.txt

# 代理轮换策略：random, round_robin, weighted
PROXY_ROTATION_STRATEGY=random
```

### 防封禁配置

```env
# 是否启用防封禁策略
ENABLE_ANTI_BAN=true

# User-Agent 轮换
ENABLE_UA_ROTATION=true

# 自动降速（检测到封禁时降低请求频率）
ENABLE_AUTO_THROTTLE=true

# 下载延迟（秒）
DOWNLOAD_DELAY=0.5
RANDOM_DELAY_RANGE=0.3

# 封禁后等待时间（秒）
BAN_WAIT_TIME=60
```

---

## 🎭 权限系统

### 角色级别

| 角色 | 代码 | 权限 |
|------|------|------|
| 超级管理员 | `super_admin` | 所有权限（包括用户管理） |
| 管理员 | `admin` | 管理站点、任务、查看数据 |
| 操作员 | `operator` | 执行爬取任务、查看数据 |
| 查看者 | `viewer` | 仅查看数据 |

### 权限检查

```python
from utils.auth import AuthManager, require_role, RoleType

auth_manager = AuthManager()

# 登录
user = auth_manager.login('admin', 'admin123')

# 检查角色
if auth_manager.has_role(user, RoleType.ADMIN.value):
    print("用户是管理员")

# 使用装饰器
@require_role(RoleType.ADMIN.value)
def some_admin_function():
    pass
```

---

## 🕷️ 自定义爬虫

### 基础爬虫类

框架提供 `BaseSpider` 基类，继承后只需实现 `parse` 方法：

```python
from core.spider_engine import BaseSpider, CrawlItem, Response
from bs4 import BeautifulSoup

class MyCustomSpider(BaseSpider):
    # 爬虫名称（必须）
    name = 'my_custom_spider'
    
    # 允许的域名
    allowed_domains = ['example.com']
    
    # 起始 URL
    start_urls = ['https://www.example.com/news']
    
    # 最大深度
    max_depth = 3
    
    # 最大页数
    max_pages = 100
    
    def parse(self, response: Response):
        """
        解析响应，提取数据
        
        Args:
            response: 响应对象
            
        Returns:
            List[CrawlItem]: 提取的数据项列表
        """
        items = []
        
        if not response.text:
            return items
        
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # 提取文章列表
        for article in soup.select('.article-item'):
            title_elem = article.select_one('.title')
            link_elem = article.select_one('a')
            
            if title_elem and link_elem:
                item = CrawlItem(
                    url=link_elem['href'],
                    title=title_elem.get_text(strip=True),
                    # content=...,
                    # publish_time=...,
                )
                items.append(item)
        
        return items
    
    def parse_links(self, response: Response):
        """
        解析链接（可选，重写以实现自定义链接提取）
        """
        # 可以调用父类方法，或自定义逻辑
        return super().parse_links(response)
```

### 注册爬虫

在 `main.py` 或初始化时注册自定义爬虫：

```python
from core.spider_engine import get_spider_engine

engine = get_spider_engine()
engine.register_spider(MyCustomSpider)

# 查看已注册的爬虫
print(engine.list_spiders())
```

---

## ⏰ 定时任务

### 配置定时爬取

```bash
# 进入交互模式
python main.py shell

# 方式一：按间隔执行（每 60 分钟）
crawler> scheduler schedule 1 interval 60

# 方式二：按 Cron 表达式执行（每天凌晨 2 点）
crawler> scheduler schedule 1 cron 0 2 * * *

# 启动调度器
crawler> scheduler start

# 查看调度状态
crawler> scheduler

# 移除定时任务
crawler> scheduler unschedule 1

# 停止调度器
crawler> scheduler stop
```

### Cron 表达式格式

```
分 时 日 月 周
│  │  │  │  │
│  │  │  │  └─ 星期 (0-7，0 和 7 都表示周日)
│  │  │  └──── 月份 (1-12)
│  │  └─────── 日期 (1-31)
│  └────────── 小时 (0-23)
└───────────── 分钟 (0-59)
```

示例：
- `0 2 * * *` - 每天凌晨 2 点
- `0 */6 * * *` - 每 6 小时
- `30 8 * * 1-5` - 工作日早上 8:30
- `0 */30 * * * *` - 每 30 分钟

---

## 📈 监控与统计

### 查看系统统计

```bash
crawler> stats
```

输出示例：
```
📊 系统统计:
--------------------------------------------------

任务状态分布:
  pending: 0
  running: 1
  completed: 5
  failed: 1

总记录数: 1256
待重跑失败任务: 3
运行中任务: 1
--------------------------------------------------
```

### 查看代理状态

```bash
crawler> proxy
```

### 查看任务详情

```bash
crawler> task info 1
```

---

## 🔍 高级功能

### 1. 代理池管理

```python
from core.proxy_manager import get_proxy_manager

proxy_manager = get_proxy_manager()

# 获取一个可用代理
proxy = proxy_manager.get_proxy()
if proxy:
    print(f"代理地址: {proxy.get_proxy_url()}")
    print(f"成功率: {proxy.get_success_rate()}%")

# 手动添加代理
proxy_manager.add_proxy_manually(
    ip='127.0.0.1',
    port=7890,
    proxy_type='http',
    username='user',  # 可选
    password='pass'   # 可选
)

# 查看代理统计
stats = proxy_manager.get_proxy_stats()
```

### 2. 数据导出

```python
from core.data_processor import DataExporter
from database.session import get_session
from database.models import CrawlRecord

exporter = DataExporter()

# 获取数据
with get_session() as session:
    records = session.query(CrawlRecord).limit(100).all()
    
    # 导出为 JSON
    exporter.export_to_json(records, './output/data.json')
    
    # 导出为 CSV
    exporter.export_to_csv(records, './output/data.csv')
```

### 3. 失败任务重跑

```python
from core.task_manager import get_task_manager

task_manager = get_task_manager()

# 自动重跑所有待重试的失败任务
await task_manager.auto_retry_failed_tasks()

# 或手动重跑特定失败任务
await task_manager.retry_failed_task(failed_task_id=1)
```

---

## 🛠️ 常见问题

### Q1: 如何处理 JavaScript 渲染的页面？

框架目前使用 `aiohttp` 发送请求，适用于静态页面。如需处理 JavaScript 渲染的页面，可以：

1. **使用 Playwright/Selenium**（需要额外安装）：
```python
# 安装依赖
pip install playwright
playwright install chromium

# 或使用 selenium
pip install selenium
```

2. **使用渲染服务**（如 Splash、Playwright Server）

### Q2: 如何处理验证码？

1. **使用验证码识别库**：
```python
pip install ddddocr pillow
```

2. **人工打码平台**（如超级鹰、云打码）

### Q3: 如何提高爬取效率？

1. **增加并发数**（注意目标站点负载）：
```env
MAX_CONCURRENT_REQUESTS=20
MAX_CONCURRENT_PER_SITE=5
```

2. **使用代理池**避免 IP 封禁

3. **优化下载延迟**：
```env
DOWNLOAD_DELAY=0.1
RANDOM_DELAY_RANGE=0.2
```

### Q4: 如何实现分布式爬取？

1. **使用 Redis 作为任务队列**
2. **使用 Redis 进行去重**
3. **多个 Worker 实例共享任务队列**

修改配置启用 Redis：
```env
DEDUPLICATION_STORAGE=redis
REDIS_HOST=localhost
REDIS_PORT=6379
```

---

## 📝 开发指南

### 添加新功能

1. **Fork 项目**
2. **创建功能分支**：`git checkout -b feature/my-feature`
3. **提交更改**：`git commit -am 'Add some feature'`
4. **推送分支**：`git push origin feature/my-feature`
5. **创建 Pull Request**

### 代码规范

- 使用 `black` 格式化代码
- 使用 `ruff` 检查代码风格
- 函数和类需要添加 docstring
- 关键逻辑需要添加注释

---

## 📄 许可证

本项目采用 MIT 许可证，详见 [LICENSE](LICENSE) 文件。

---

## 🤝 贡献

欢迎提交 Issue 和 Pull Request！

---

## 📚 参考资源

- [aiohttp 文档](https://docs.aiohttp.org/)
- [BeautifulSoup 文档](https://www.crummy.com/software/BeautifulSoup/bs4/doc/)
- [SQLAlchemy 文档](https://docs.sqlalchemy.org/)
- [APScheduler 文档](https://apscheduler.readthedocs.io/)

---

## ⭐ Star History

如果你觉得这个项目对你有帮助，请给一个 Star ⭐

---

## 📧 联系方式

如有问题或建议，请提交 Issue 或联系维护者。

---

**免责声明**：本框架仅供学习和研究使用，请遵守目标网站的 `robots.txt` 规则和相关法律法规。使用者应对其使用本框架的行为负责。
