"""
多源网络爬虫聚合采集框架 - 爬虫引擎模块

功能：
1. 基础爬虫类（供用户继承扩展）
2. 爬虫引擎核心（调度、执行）
3. URL 队列管理
4. 深度控制
5. 多站点并行爬取

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional, Dict, Any, List, Set, Callable, AsyncGenerator
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from config.settings import settings
from core.request_scheduler import RequestScheduler, Request, Response
from core.data_processor import DataProcessor
from database.models import Site, CrawlTask, CrawlRecord, TaskStatus
from database.session import get_session
from utils.helpers import extract_domain, normalize_url, is_valid_url
from utils.logger import get_logger


logger = get_logger('spider_engine')


@dataclass
class CrawlItem:
    """
    爬取项
    
    封装从页面提取的数据项
    """
    
    url: str
    title: Optional[str] = None
    content: Optional[str] = None
    meta_data: Dict[str, Any] = field(default_factory=dict)
    publish_time: Optional[datetime] = None
    
    # 额外信息
    depth: int = 0
    response_status: Optional[int] = None
    response_headers: Dict[str, str] = field(default_factory=dict)
    response_time: float = 0.0
    
    def to_record(self, site_id: int, task_id: Optional[int] = None) -> CrawlRecord:
        """
        转换为爬取记录
        
        Args:
            site_id: 站点 ID
            task_id: 任务 ID（可选）
            
        Returns:
            CrawlRecord: 爬取记录对象
        """
        record = CrawlRecord(
            url=self.url,
            title=self.title,
            content=self.content,
            meta_data=self.meta_data if self.meta_data else None,
            publish_time=self.publish_time,
            site_id=site_id,
            task_id=task_id,
            crawl_depth=self.depth,
            response_status=self.response_status,
            response_headers=self.response_headers if self.response_headers else None,
            response_time=self.response_time,
        )
        record.set_url_fingerprint()
        return record


class BaseSpider(ABC):
    """
    基础爬虫类
    
    所有自定义爬虫都应该继承此类，实现必要的抽象方法
    """
    
    # 爬虫名称（必须在子类中定义）
    name: str = ''
    
    # 允许的域名列表
    allowed_domains: List[str] = []
    
    # 禁止的域名列表
    denied_domains: List[str] = []
    
    # 起始 URL 列表
    start_urls: List[str] = []
    
    # 最大爬取深度
    max_depth: int = 3
    
    # 最大爬取页数
    max_pages: int = 1000
    
    def __init__(self, site_id: Optional[int] = None, task_id: Optional[int] = None):
        """
        初始化爬虫
        
        Args:
            site_id: 站点 ID（可选）
            task_id: 任务 ID（可选）
        """
        self.site_id = site_id
        self.task_id = task_id
        
        # 已访问的 URL 集合
        self._visited_urls: Set[str] = set()
        
        # 待爬取的 URL 队列
        self._url_queue: asyncio.Queue = asyncio.Queue()
        
        # 统计信息
        self._stats = {
            'total_urls': 0,
            'crawled_urls': 0,
            'success_urls': 0,
            'failed_urls': 0,
            'items_extracted': 0,
            'start_time': None,
            'end_time': None,
        }
    
    @abstractmethod
    def parse(self, response: Response) -> Optional[List[CrawlItem]]:
        """
        解析响应，提取数据
        
        这是必须实现的抽象方法
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[List[CrawlItem]]: 提取的数据项列表
        """
        pass
    
    def parse_links(self, response: Response) -> List[str]:
        """
        解析响应中的链接
        
        可以在子类中重写以实现自定义链接提取逻辑
        
        Args:
            response: 响应对象
            
        Returns:
            List[str]: 提取的链接列表
        """
        links = []
        
        if not response.text:
            return links
        
        try:
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 提取所有 <a> 标签的 href
            for a_tag in soup.find_all('a', href=True):
                href = a_tag['href']
                
                # 跳过空链接和特殊链接
                if not href or href.startswith(('#', 'javascript:', 'mailto:', 'tel:')):
                    continue
                
                # 构建完整 URL
                full_url = urljoin(response.url, href)
                
                # 标准化 URL
                normalized_url = normalize_url(full_url, response.url)
                
                # 检查是否允许访问
                if self._should_follow(normalized_url):
                    links.append(normalized_url)
                    
        except Exception as e:
            logger.error(f"解析链接失败: {e}")
        
        return links
    
    def _should_follow(self, url: str) -> bool:
        """
        检查是否应该跟随链接
        
        Args:
            url: 链接 URL
            
        Returns:
            bool: 是否应该跟随
        """
        # 检查 URL 有效性
        if not is_valid_url(url):
            return False
        
        # 提取域名
        domain = extract_domain(url)
        
        # 检查禁止的域名
        for denied in self.denied_domains:
            if denied in domain:
                return False
        
        # 检查允许的域名（如果有定义）
        if self.allowed_domains:
            for allowed in self.allowed_domains:
                if allowed in domain:
                    return True
            return False
        
        # 默认允许
        return True
    
    async def start_requests(self) -> AsyncGenerator[Request, None]:
        """
        生成起始请求
        
        可以在子类中重写以添加自定义请求头、Cookie 等
        
        Yields:
            Request: 请求对象
        """
        for url in self.start_urls:
            yield Request(url=url, meta={'depth': 0})
    
    def handle_error(self, request: Request, exception: Exception) -> Optional[Request]:
        """
        处理请求错误
        
        可以在子类中重写以实现自定义错误处理逻辑
        
        Args:
            request: 失败的请求
            exception: 异常对象
            
        Returns:
            Optional[Request]: 新的重试请求（如果需要）
        """
        logger.warning(f"请求失败: {request.url}, 错误: {exception}")
        return None
    
    def get_stats(self) -> Dict[str, Any]:
        """
        获取爬虫统计信息
        
        Returns:
            Dict: 统计信息
        """
        stats = self._stats.copy()
        
        # 计算耗时
        if stats['start_time']:
            end_time = stats['end_time'] or datetime.now()
            stats['duration_seconds'] = int((end_time - stats['start_time']).total_seconds())
        
        # 计算成功率
        if stats['crawled_urls'] > 0:
            stats['success_rate'] = round(
                (stats['success_urls'] / stats['crawled_urls']) * 100, 2
            )
        else:
            stats['success_rate'] = 0.0
        
        return stats


class GenericSpider(BaseSpider):
    """
    通用爬虫
    
    一个简单的通用爬虫实现，可以爬取任何网站的基本信息
    """
    
    name = 'generic_spider'
    
    def parse(self, response: Response) -> Optional[List[CrawlItem]]:
        """
        解析响应，提取标题和正文
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[List[CrawlItem]]: 数据项列表
        """
        items = []
        
        if not response.text:
            return items
        
        try:
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 提取标题
            title = None
            if soup.title:
                title = soup.title.string
            if not title:
                h1 = soup.find('h1')
                if h1:
                    title = h1.get_text(strip=True)
            
            # 提取正文（尝试多种方式）
            content = self._extract_content(soup)
            
            # 提取元数据
            meta_data = self._extract_meta(soup)
            
            # 提取发布时间
            publish_time = self._extract_publish_time(soup, response.text)
            
            # 获取深度
            depth = response.request.meta.get('depth', 0) if response.request else 0
            
            item = CrawlItem(
                url=response.url,
                title=title,
                content=content,
                meta_data=meta_data,
                publish_time=publish_time,
                depth=depth,
                response_status=response.status,
                response_headers=response.headers,
                response_time=response.response_time,
            )
            
            items.append(item)
            self._stats['items_extracted'] += 1
            
        except Exception as e:
            logger.error(f"解析页面失败: {response.url}, 错误: {e}")
        
        return items
    
    def _extract_content(self, soup: BeautifulSoup) -> str:
        """
        提取页面正文内容
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            str: 正文内容
        """
        # 尝试查找常见的内容容器
        content_selectors = [
            'article',
            'main',
            '.content',
            '.article-content',
            '.post-content',
            '#content',
            '.main-content',
        ]
        
        for selector in content_selectors:
            element = soup.select_one(selector)
            if element:
                # 移除脚本和样式标签
                for tag in element(['script', 'style', 'nav', 'header', 'footer', 'aside']):
                    tag.decompose()
                return element.get_text(separator='\n', strip=True)
        
        # 如果找不到特定容器，尝试获取 body 内容
        body = soup.body
        if body:
            for tag in body(['script', 'style']):
                tag.decompose()
            return body.get_text(separator='\n', strip=True)
        
        return ''
    
    def _extract_meta(self, soup: BeautifulSoup) -> Dict[str, Any]:
        """
        提取页面元数据
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Dict: 元数据字典
        """
        meta_data = {}
        
        # 提取 meta 标签
        for meta in soup.find_all('meta'):
            name = meta.get('name') or meta.get('property') or meta.get('http-equiv')
            content = meta.get('content')
            
            if name and content:
                meta_data[name] = content
        
        # 提取 Open Graph 标签
        og_tags = {}
        for meta in soup.find_all('meta', property=re.compile(r'^og:')):
            property_name = meta.get('property', '')
            content = meta.get('content', '')
            og_tags[property_name] = content
        
        if og_tags:
            meta_data['open_graph'] = og_tags
        
        return meta_data
    
    def _extract_publish_time(self, soup: BeautifulSoup, text: str) -> Optional[datetime]:
        """
        提取发布时间
        
        Args:
            soup: BeautifulSoup 对象
            text: 原始文本
            
        Returns:
            Optional[datetime]: 发布时间
        """
        # 尝试查找 time 标签
        time_tag = soup.find('time')
        if time_tag:
            datetime_attr = time_tag.get('datetime')
            if datetime_attr:
                try:
                    # 尝试解析 ISO 格式
                    return datetime.fromisoformat(datetime_attr.replace('Z', '+00:00'))
                except Exception:
                    pass
        
        # 尝试查找 meta 标签中的时间
        meta_time_selectors = [
            'meta[property="article:published_time"]',
            'meta[name="publish-date"]',
            'meta[name="date"]',
            'meta[property="og:published_time"]',
        ]
        
        for selector in meta_time_selectors:
            meta = soup.select_one(selector)
            if meta:
                content = meta.get('content')
                if content:
                    try:
                        return datetime.fromisoformat(content.replace('Z', '+00:00'))
                    except Exception:
                        pass
        
        return None


class SpiderEngine:
    """
    爬虫引擎
    
    负责调度和执行爬虫任务
    """
    
    def __init__(self):
        self.config = settings.crawler
        self.request_scheduler = RequestScheduler()
        self.data_processor = DataProcessor()
        
        # 已注册的爬虫类
        self._spider_registry: Dict[str, type] = {}
        
        # 注册默认爬虫
        self.register_spider(GenericSpider)
    
    def register_spider(self, spider_class: type):
        """
        注册爬虫类
        
        Args:
            spider_class: 爬虫类（必须继承 BaseSpider）
        """
        if not issubclass(spider_class, BaseSpider):
            raise ValueError(f"爬虫类 {spider_class.__name__} 必须继承 BaseSpider")
        
        spider_name = spider_class.name
        if not spider_name:
            raise ValueError(f"爬虫类 {spider_class.__name__} 必须定义 name 属性")
        
        self._spider_registry[spider_name] = spider_class
        logger.info(f"已注册爬虫: {spider_name}")
    
    def get_spider_class(self, spider_name: str) -> Optional[type]:
        """
        获取爬虫类
        
        Args:
            spider_name: 爬虫名称
            
        Returns:
            Optional[type]: 爬虫类
        """
        return self._spider_registry.get(spider_name)
    
    def list_spiders(self) -> List[str]:
        """
        列出所有已注册的爬虫
        
        Returns:
            List[str]: 爬虫名称列表
        """
        return list(self._spider_registry.keys())
    
    async def run_spider(self, spider: BaseSpider,
                          max_concurrent: Optional[int] = None) -> Dict[str, Any]:
        """
        运行爬虫
        
        Args:
            spider: 爬虫实例
            max_concurrent: 最大并发数
            
        Returns:
            Dict: 运行统计信息
        """
        if max_concurrent is None:
            max_concurrent = self.config.max_concurrent_requests
        
        logger.info(f"开始运行爬虫: {spider.name}")
        
        # 记录开始时间
        spider._stats['start_time'] = datetime.now()
        
        # 初始化 URL 队列
        await self._init_url_queue(spider)
        
        # 统计总 URL 数
        spider._stats['total_urls'] = spider._url_queue.qsize()
        
        # 创建信号量控制并发
        semaphore = asyncio.Semaphore(max_concurrent)
        
        # 工作者任务
        async def worker():
            while True:
                try:
                    # 获取请求（非阻塞）
                    try:
                        request = spider._url_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        # 队列为空，检查是否还有正在处理的请求
                        await asyncio.sleep(0.1)
                        continue
                    
                    async with semaphore:
                        await self._process_request(spider, request)
                        
                except Exception as e:
                    logger.error(f"工作者任务异常: {e}")
                    break
        
        # 创建多个工作者
        workers = [asyncio.create_task(worker()) for _ in range(max_concurrent)]
        
        # 等待队列处理完成
        while not spider._url_queue.empty():
            await asyncio.sleep(1)
        
        # 等待所有工作者完成
        await asyncio.sleep(2)
        
        # 取消所有工作者
        for w in workers:
            w.cancel()
        
        # 刷新数据处理器
        self.data_processor.flush()
        
        # 记录结束时间
        spider._stats['end_time'] = datetime.now()
        
        stats = spider.get_stats()
        logger.info(f"爬虫运行完成: {spider.name}")
        logger.info(f"统计: {stats}")
        
        return stats
    
    async def _init_url_queue(self, spider: BaseSpider):
        """
        初始化 URL 队列
        
        Args:
            spider: 爬虫实例
        """
        # 从起始 URL 生成请求
        async for request in spider.start_requests():
            # 检查是否已访问
            url_fp = CrawlRecord.generate_fingerprint(request.url)
            if url_fp not in spider._visited_urls:
                spider._visited_urls.add(url_fp)
                await spider._url_queue.put(request)
    
    async def _process_request(self, spider: BaseSpider, request: Request):
        """
        处理单个请求
        
        Args:
            spider: 爬虫实例
            request: 请求对象
        """
        try:
            # 获取当前深度
            current_depth = request.meta.get('depth', 0)
            
            # 检查深度限制
            if current_depth >= spider.max_depth:
                logger.debug(f"达到最大深度，跳过: {request.url}")
                return
            
            # 检查页面数量限制
            if spider._stats['crawled_urls'] >= spider.max_pages:
                logger.debug(f"达到最大页数，跳过: {request.url}")
                return
            
            logger.debug(f"处理请求: {request.url} (深度: {current_depth})")
            
            # 发送请求
            try:
                response = await self.request_scheduler.fetch(request)
                spider._stats['crawled_urls'] += 1
                
                if response.ok:
                    spider._stats['success_urls'] += 1
                else:
                    spider._stats['failed_urls'] += 1
                    logger.warning(f"请求失败，状态码: {response.status}")
                    
            except Exception as e:
                spider._stats['crawled_urls'] += 1
                spider._stats['failed_urls'] += 1
                
                # 调用错误处理
                retry_request = spider.handle_error(request, e)
                if retry_request:
                    await spider._url_queue.put(retry_request)
                return
            
            # 解析响应提取数据
            items = spider.parse(response)
            if items:
                for item in items:
                    # 处理数据
                    record = item.to_record(spider.site_id, spider.task_id)
                    self.data_processor.process(record)
            
            # 解析链接并添加到队列
            if current_depth < spider.max_depth - 1:
                links = spider.parse_links(response)
                for link in links:
                    # 检查是否已访问
                    url_fp = CrawlRecord.generate_fingerprint(link)
                    if url_fp not in spider._visited_urls:
                        spider._visited_urls.add(url_fp)
                        
                        # 创建新请求
                        new_request = Request(
                            url=link,
                            meta={'depth': current_depth + 1}
                        )
                        await spider._url_queue.put(new_request)
                        
        except Exception as e:
            logger.error(f"处理请求异常: {request.url}, 错误: {e}")
    
    async def run_task(self, task_id: int) -> Dict[str, Any]:
        """
        运行爬取任务
        
        Args:
            task_id: 任务 ID
            
        Returns:
            Dict: 运行统计信息
        """
        with get_session() as session:
            from database.models import CrawlTask, Site, TaskStatus
            
            task = session.query(CrawlTask).filter(
                CrawlTask.id == task_id,
                CrawlTask.is_deleted == False
            ).first()
            
            if not task:
                raise ValueError(f"任务不存在: {task_id}")
            
            # 获取站点信息
            site = session.query(Site).filter(
                Site.id == task.site_id,
                Site.is_deleted == False
            ).first()
            
            if not site:
                raise ValueError(f"站点不存在: {task.site_id}")
            
            # 获取爬虫类
            spider_class = self.get_spider_class(site.spider_name)
            if not spider_class:
                raise ValueError(f"爬虫不存在: {site.spider_name}")
            
            # 更新任务状态
            task.status = TaskStatus.RUNNING.value
            task.started_at = datetime.utcnow()
            session.commit()
        
        try:
            # 创建爬虫实例
            spider = spider_class(site_id=site.id, task_id=task.id)
            
            # 配置爬虫参数
            if task.max_depth is not None:
                spider.max_depth = task.max_depth
            else:
                spider.max_depth = site.max_depth
            
            if task.max_pages is not None:
                spider.max_pages = task.max_pages
            else:
                spider.max_pages = site.max_pages
            
            # 配置允许的域名
            if site.allow_domains:
                spider.allowed_domains = site.allow_domains
            
            if site.deny_domains:
                spider.denied_domains = site.deny_domains
            
            # 配置起始 URL
            if task.start_urls:
                spider.start_urls = task.start_urls
            else:
                spider.start_urls = [site.base_url]
            
            # 运行爬虫
            stats = await self.run_spider(spider)
            
            # 更新任务状态
            with get_session() as session:
                task = session.query(CrawlTask).get(task_id)
                if task:
                    task.status = TaskStatus.COMPLETED.value
                    task.completed_at = datetime.utcnow()
                    task.crawled_urls = stats.get('crawled_urls', 0)
                    task.success_urls = stats.get('success_urls', 0)
                    task.failed_urls = stats.get('failed_urls', 0)
                    session.commit()
            
            return stats
            
        except Exception as e:
            logger.error(f"运行任务失败: {e}")
            
            # 更新任务状态
            with get_session() as session:
                task = session.query(CrawlTask).get(task_id)
                if task:
                    task.status = TaskStatus.FAILED.value
                    task.status_message = str(e)[:500]
                    task.completed_at = datetime.utcnow()
                    session.commit()
            
            raise


# 全局引擎实例
_engine: Optional[SpiderEngine] = None


def get_spider_engine() -> SpiderEngine:
    """
    获取全局爬虫引擎实例
    
    Returns:
        SpiderEngine: 爬虫引擎
    """
    global _engine
    if _engine is None:
        _engine = SpiderEngine()
    return _engine
