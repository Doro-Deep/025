"""
多源网络爬虫聚合采集框架 - 新闻网站爬虫示例

功能：
1. 爬取新闻网站的文章列表和详情
2. 提取标题、内容、发布时间、作者等信息
3. 支持分页爬取

作者：爬虫框架开发团队
版本：1.0.0
"""

import re
from datetime import datetime
from typing import Optional, List, Dict, Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from core.spider_engine import BaseSpider, CrawlItem, Response
from utils.logger import get_logger


logger = get_logger('news_spider')


class NewsSpider(BaseSpider):
    """
    通用新闻网站爬虫
    
    可以爬取大多数新闻网站的文章内容
    """
    
    name = 'news_spider'
    
    # 新闻页面 URL 模式（用于识别文章详情页）
    article_url_patterns = [
        r'/article/\d+',
        r'/news/\d+',
        r'/a/\d+',
        r'/detail/\d+',
        r'/content/\d+',
        r'\d{4}/\d{4}/\d+\.html',
        r'\d{8}/\d+\.html',
    ]
    
    # 列表页 URL 模式
    list_url_patterns = [
        r'/list/\d+',
        r'/category/\d+',
        r'/channel/\d+',
        r'/news/',
        r'/articles/',
    ]
    
    def __init__(self, site_id: Optional[int] = None, task_id: Optional[int] = None):
        super().__init__(site_id, task_id)
        
        # 已提取的文章 URL
        self._extracted_articles: set = set()
    
    def parse(self, response: Response) -> Optional[List[CrawlItem]]:
        """
        解析响应
        
        根据页面类型（列表页/详情页）执行不同的解析逻辑
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[List[CrawlItem]]: 数据项列表
        """
        items = []
        
        if not response.text:
            return items
        
        # 判断页面类型
        is_article_page = self._is_article_page(response.url)
        
        if is_article_page:
            # 解析文章详情页
            article_item = self._parse_article_page(response)
            if article_item:
                items.append(article_item)
                self._stats['items_extracted'] += 1
        else:
            # 解析列表页，提取文章链接
            # 列表页不生成数据项，只用于发现文章链接
            pass
        
        return items
    
    def parse_links(self, response: Response) -> List[str]:
        """
        解析响应中的链接
        
        重写此方法以优先提取文章链接
        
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
            
            # 获取当前深度
            current_depth = response.request.meta.get('depth', 0) if response.request else 0
            
            # 提取所有链接
            all_links = []
            for a_tag in soup.find_all('a', href=True):
                href = a_tag['href']
                
                if not href or href.startswith(('#', 'javascript:', 'mailto:', 'tel:')):
                    continue
                
                full_url = urljoin(response.url, href)
                normalized_url = self._normalize_news_url(full_url)
                
                if not normalized_url:
                    continue
                
                if not self._should_follow(normalized_url):
                    continue
                
                all_links.append(normalized_url)
            
            # 分类处理链接
            article_links = []
            list_links = []
            other_links = []
            
            for link in all_links:
                url_fp = CrawlItem.__annotations__  # 只是为了获取类型，实际使用 generate_fingerprint
                from core.spider_engine import CrawlRecord
                url_fp = CrawlRecord.generate_fingerprint(link)
                
                if url_fp in self._visited_urls:
                    continue
                
                if self._is_article_page(link):
                    article_links.append(link)
                elif self._is_list_page(link):
                    list_links.append(link)
                else:
                    other_links.append(link)
            
            # 优先添加文章链接
            links.extend(article_links)
            
            # 如果深度允许，添加列表页链接（用于发现更多文章）
            if current_depth < self.max_depth - 1:
                links.extend(list_links)
            
            logger.debug(f"从页面提取链接: 文章 {len(article_links)}, 列表 {len(list_links)}")
            
        except Exception as e:
            logger.error(f"解析新闻链接失败: {e}")
        
        return links
    
    def _parse_article_page(self, response: Response) -> Optional[CrawlItem]:
        """
        解析文章详情页
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[CrawlItem]: 文章数据项
        """
        try:
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 提取标题
            title = self._extract_article_title(soup, response.url)
            
            # 提取内容
            content = self._extract_article_content(soup)
            
            # 提取元数据
            meta_data = self._extract_article_meta(soup)
            
            # 提取发布时间
            publish_time = self._extract_publish_time(soup, response.text, response.url)
            
            # 提取作者
            author = self._extract_author(soup, response.text)
            if author:
                meta_data['author'] = author
            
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
            
            logger.info(f"解析文章: {title or response.url}")
            
            return item
            
        except Exception as e:
            logger.error(f"解析文章页面失败: {response.url}, 错误: {e}")
            return None
    
    def _extract_article_title(self, soup: BeautifulSoup, url: str) -> Optional[str]:
        """
        提取文章标题
        
        Args:
            soup: BeautifulSoup 对象
            url: 页面 URL
            
        Returns:
            Optional[str]: 标题
        """
        # 尝试多种选择器
        title_selectors = [
            'h1.article-title',
            'h1.news-title',
            'h1.title',
            '.article-title h1',
            '.news-title h1',
            '.title h1',
            'h1',
        ]
        
        for selector in title_selectors:
            try:
                element = soup.select_one(selector)
                if element:
                    text = element.get_text(strip=True)
                    if text and len(text) > 5:
                        return text
            except Exception:
                continue
        
        # 尝试 meta 标签
        meta_title = soup.find('meta', property='og:title')
        if meta_title:
            content = meta_title.get('content')
            if content:
                return content
        
        meta_title = soup.find('meta', {'name': 'title'})
        if meta_title:
            content = meta_title.get('content')
            if content:
                return content
        
        # 最后尝试 title 标签
        if soup.title:
            return soup.title.string
        
        return None
    
    def _extract_article_content(self, soup: BeautifulSoup) -> Optional[str]:
        """
        提取文章正文内容
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Optional[str]: 正文内容
        """
        # 尝试多种内容容器选择器
        content_selectors = [
            'article .content',
            'article .article-content',
            'article .news-content',
            '.article-content',
            '.news-content',
            '.post-content',
            '.entry-content',
            '.content-article',
            '#article-content',
            '#news-content',
            '#content',
            'article',
        ]
        
        for selector in content_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    # 移除不需要的标签
                    for tag in element([
                        'script', 'style', 'nav', 'header', 'footer',
                        'aside', 'iframe', 'noscript', 'ins',
                        '.ad', '.ads', '.advertisement',
                        '.related', '.recommend', '.similar',
                        '.comment', '.comments', '#comments'
                    ]):
                        tag.decompose()
                    
                    text = element.get_text(separator='\n', strip=True)
                    if text and len(text) > 100:
                        return text
            except Exception:
                continue
        
        # 如果找不到特定容器，尝试获取所有 p 标签
        paragraphs = soup.find_all('p')
        if paragraphs:
            text_parts = []
            for p in paragraphs:
                text = p.get_text(strip=True)
                if text and len(text) > 20:
                    text_parts.append(text)
            
            if text_parts:
                return '\n\n'.join(text_parts)
        
        return None
    
    def _extract_article_meta(self, soup: BeautifulSoup) -> Dict[str, Any]:
        """
        提取文章元数据
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Dict: 元数据字典
        """
        meta_data = {}
        
        # 提取 meta 标签
        for meta in soup.find_all('meta'):
            name = meta.get('name') or meta.get('property')
            content = meta.get('content')
            
            if name and content:
                # 过滤掉太长的内容
                if len(content) < 500:
                    meta_data[name] = content
        
        # 提取 Open Graph 数据
        og_data = {}
        for meta in soup.find_all('meta', property=lambda x: x and x.startswith('og:')):
            prop = meta.get('property', '')
            content = meta.get('content', '')
            if prop and content:
                og_data[prop] = content
        
        if og_data:
            meta_data['open_graph'] = og_data
        
        return meta_data
    
    def _extract_publish_time(self, soup: BeautifulSoup, text: str, url: str) -> Optional[datetime]:
        """
        提取发布时间
        
        Args:
            soup: BeautifulSoup 对象
            text: 原始文本
            url: 页面 URL
            
        Returns:
            Optional[datetime]: 发布时间
        """
        # 1. 尝试 time 标签
        time_tags = soup.find_all('time')
        for time_tag in time_tags:
            datetime_attr = time_tag.get('datetime') or time_tag.get('pubdate')
            if datetime_attr:
                parsed = self._parse_datetime(datetime_attr)
                if parsed:
                    return parsed
        
        # 2. 尝试 meta 标签
        meta_time_selectors = [
            'meta[property="article:published_time"]',
            'meta[name="publish-date"]',
            'meta[name="date"]',
            'meta[property="og:published_time"]',
            'meta[name="pubdate"]',
        ]
        
        for selector in meta_time_selectors:
            meta = soup.select_one(selector)
            if meta:
                content = meta.get('content')
                if content:
                    parsed = self._parse_datetime(content)
                    if parsed:
                        return parsed
        
        # 3. 尝试从 URL 中提取日期
        date_from_url = self._extract_date_from_url(url)
        if date_from_url:
            return date_from_url
        
        # 4. 尝试从文本中匹配日期模式
        date_patterns = [
            r'(\d{4})[-/年](\d{1,2})[-/月](\d{1,2})[日]?\s*(\d{1,2})?:?(\d{1,2})?:?(\d{1,2})?',
            r'(\d{4})(\d{2})(\d{2})',
        ]
        
        for pattern in date_patterns:
            matches = re.findall(pattern, text)
            for match in matches:
                try:
                    if len(match) >= 6 and match[3]:
                        # 包含时间
                        dt = datetime(
                            int(match[0]), int(match[1]), int(match[2]),
                            int(match[3]) if match[3] else 0,
                            int(match[4]) if match[4] else 0,
                            int(match[5]) if match[5] else 0
                        )
                    elif len(match) == 3:
                        # 只有日期
                        dt = datetime(int(match[0]), int(match[1]), int(match[2]))
                    else:
                        continue
                    
                    # 验证日期合理性
                    now = datetime.now()
                    if dt < datetime(2000, 1, 1) or dt > now:
                        continue
                    
                    return dt
                except Exception:
                    continue
        
        return None
    
    def _parse_datetime(self, date_str: str) -> Optional[datetime]:
        """
        解析日期时间字符串
        
        Args:
            date_str: 日期时间字符串
            
        Returns:
            Optional[datetime]: 解析后的 datetime 对象
        """
        if not date_str:
            return None
        
        # 清理字符串
        date_str = date_str.strip()
        
        # 尝试多种格式
        formats = [
            '%Y-%m-%dT%H:%M:%S%z',
            '%Y-%m-%dT%H:%M:%S',
            '%Y-%m-%d %H:%M:%S',
            '%Y-%m-%d %H:%M',
            '%Y-%m-%d',
            '%Y/%m/%d %H:%M:%S',
            '%Y/%m/%d',
            '%Y年%m月%d日 %H:%M:%S',
            '%Y年%m月%d日 %H:%M',
            '%Y年%m月%d日',
        ]
        
        # 处理时区
        date_str = date_str.replace('Z', '+00:00')
        
        for fmt in formats:
            try:
                dt = datetime.strptime(date_str, fmt)
                return dt
            except Exception:
                continue
        
        # 尝试使用 dateutil
        try:
            from dateutil import parser
            dt = parser.parse(date_str, fuzzy=True)
            return dt
        except Exception:
            pass
        
        return None
    
    def _extract_date_from_url(self, url: str) -> Optional[datetime]:
        """
        从 URL 中提取日期
        
        Args:
            url: URL 字符串
            
        Returns:
            Optional[datetime]: 日期
        """
        # 匹配 URL 中的日期模式
        patterns = [
            r'/(\d{4})/(\d{2})/(\d{2})/',
            r'/(\d{4})(\d{2})(\d{2})/',
            r'-(\d{4})(\d{2})(\d{2})-',
            r'/(\d{4})-(\d{2})-(\d{2})/',
        ]
        
        for pattern in patterns:
            match = re.search(pattern, url)
            if match:
                try:
                    year = int(match.group(1))
                    month = int(match.group(2))
                    day = int(match.group(3))
                    
                    # 验证日期
                    dt = datetime(year, month, day)
                    now = datetime.now()
                    
                    if 2000 <= year <= now.year:
                        return dt
                except Exception:
                    continue
        
        return None
    
    def _extract_author(self, soup: BeautifulSoup, text: str) -> Optional[str]:
        """
        提取作者
        
        Args:
            soup: BeautifulSoup 对象
            text: 原始文本
            
        Returns:
            Optional[str]: 作者
        """
        # 尝试 meta 标签
        meta_author = soup.find('meta', {'name': 'author'})
        if meta_author:
            content = meta_author.get('content')
            if content:
                return content
        
        meta_author = soup.find('meta', property='article:author')
        if meta_author:
            content = meta_author.get('content')
            if content:
                return content
        
        # 尝试选择器
        author_selectors = [
            '.author',
            '.article-author',
            '.news-author',
            '.byline',
            '#author',
        ]
        
        for selector in author_selectors:
            try:
                element = soup.select_one(selector)
                if element:
                    text = element.get_text(strip=True)
                    if text and len(text) < 50:
                        # 移除前缀
                        for prefix in ['作者：', '作者:', '编辑：', '编辑:', '来源：', '来源:']:
                            if text.startswith(prefix):
                                text = text[len(prefix):].strip()
                        return text
            except Exception:
                continue
        
        return None
    
    def _is_article_page(self, url: str) -> bool:
        """
        判断是否为文章详情页
        
        Args:
            url: URL 字符串
            
        Returns:
            bool: 是否为文章页
        """
        for pattern in self.article_url_patterns:
            if re.search(pattern, url):
                return True
        
        # 检查 URL 特征
        parsed = urlparse(url)
        path = parsed.path
        
        # 排除列表页特征
        list_indicators = ['list', 'category', 'channel', 'index', 'page']
        for indicator in list_indicators:
            if indicator in path.lower():
                return False
        
        # 如果路径较深，可能是文章页
        path_parts = [p for p in path.split('/') if p]
        if len(path_parts) >= 3:
            return True
        
        return False
    
    def _is_list_page(self, url: str) -> bool:
        """
        判断是否为列表页
        
        Args:
            url: URL 字符串
            
        Returns:
            bool: 是否为列表页
        """
        for pattern in self.list_url_patterns:
            if re.search(pattern, url):
                return True
        
        # 检查分页参数
        parsed = urlparse(url)
        query = parsed.query.lower()
        
        page_params = ['page=', 'p=', 'pg=', 'index=']
        for param in page_params:
            if param in query:
                return True
        
        return False
    
    def _normalize_news_url(self, url: str) -> Optional[str]:
        """
        标准化新闻 URL
        
        Args:
            url: 原始 URL
            
        Returns:
            Optional[str]: 标准化后的 URL
        """
        if not url:
            return None
        
        # 解析 URL
        try:
            parsed = urlparse(url)
            
            # 只处理 http/https
            if parsed.scheme not in ['http', 'https']:
                return None
            
            # 构建标准化 URL
            normalized = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
            
            # 保留必要的查询参数（如文章 ID）
            if parsed.query:
                # 过滤掉不必要的参数
                important_params = ['id', 'aid', 'article_id', 'news_id', 'cid']
                query_params = {}
                
                for pair in parsed.query.split('&'):
                    if '=' in pair:
                        key, value = pair.split('=', 1)
                        if key.lower() in important_params:
                            query_params[key] = value
                
                if query_params:
                    query_string = '&'.join([f"{k}={v}" for k, v in query_params.items()])
                    normalized += f"?{query_string}"
            
            return normalized
            
        except Exception:
            return None
