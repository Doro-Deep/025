"""
多源网络爬虫聚合采集框架 - 博客网站爬虫示例

功能：
1. 爬取博客文章
2. 提取标签、分类、评论数等信息
3. 支持博主信息提取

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


logger = get_logger('blog_spider')


class BlogSpider(BaseSpider):
    """
    博客网站爬虫
    
    专门用于爬取博客平台的文章
    """
    
    name = 'blog_spider'
    
    # 博客文章 URL 模式
    article_url_patterns = [
        r'/post/\d+',
        r'/article/\d+',
        r'/blog/\d+',
        r'/archives/\d+',
        r'/p/\w+',
        r'\d{4}/\d{2}/\d{2}/[^/]+\.html',
    ]
    
    def __init__(self, site_id: Optional[int] = None, task_id: Optional[int] = None):
        super().__init__(site_id, task_id)
    
    def parse(self, response: Response) -> Optional[List[CrawlItem]]:
        """
        解析博客页面
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[List[CrawlItem]]: 数据项列表
        """
        items = []
        
        if not response.text:
            return items
        
        # 判断是否为文章页
        if self._is_article_page(response.url):
            article_item = self._parse_blog_article(response)
            if article_item:
                items.append(article_item)
                self._stats['items_extracted'] += 1
        
        return items
    
    def parse_links(self, response: Response) -> List[str]:
        """
        解析博客页面链接
        
        Args:
            response: 响应对象
            
        Returns:
            List[str]: 链接列表
        """
        links = []
        
        if not response.text:
            return links
        
        try:
            soup = BeautifulSoup(response.text, 'html.parser')
            current_depth = response.request.meta.get('depth', 0) if response.request else 0
            
            article_links = []
            other_links = []
            
            for a_tag in soup.find_all('a', href=True):
                href = a_tag['href']
                
                if not href or href.startswith(('#', 'javascript:', 'mailto:', 'tel:')):
                    continue
                
                full_url = urljoin(response.url, href)
                
                if not self._should_follow(full_url):
                    continue
                
                from core.spider_engine import CrawlRecord
                url_fp = CrawlRecord.generate_fingerprint(full_url)
                
                if url_fp in self._visited_urls:
                    continue
                
                if self._is_article_page(full_url):
                    article_links.append(full_url)
                else:
                    other_links.append(full_url)
            
            # 优先添加文章链接
            links.extend(article_links)
            
            # 深度允许时添加其他链接
            if current_depth < self.max_depth - 1:
                links.extend(other_links[:20])  # 限制数量
            
            logger.debug(f"从博客页面提取链接: 文章 {len(article_links)}, 其他 {min(len(other_links), 20)}")
            
        except Exception as e:
            logger.error(f"解析博客链接失败: {e}")
        
        return links
    
    def _parse_blog_article(self, response: Response) -> Optional[CrawlItem]:
        """
        解析博客文章
        
        Args:
            response: 响应对象
            
        Returns:
            Optional[CrawlItem]: 文章数据项
        """
        try:
            soup = BeautifulSoup(response.text, 'html.parser')
            
            # 提取标题
            title = self._extract_title(soup)
            
            # 提取内容
            content = self._extract_content(soup)
            
            # 提取元数据
            meta_data = self._extract_meta(soup)
            
            # 提取发布时间
            publish_time = self._extract_publish_time(soup, response.url)
            
            # 提取博主信息
            blogger = self._extract_blogger(soup)
            if blogger:
                meta_data['blogger'] = blogger
            
            # 提取标签
            tags = self._extract_tags(soup)
            if tags:
                meta_data['tags'] = tags
            
            # 提取分类
            categories = self._extract_categories(soup)
            if categories:
                meta_data['categories'] = categories
            
            # 提取评论数
            comment_count = self._extract_comment_count(soup, response.text)
            if comment_count is not None:
                meta_data['comment_count'] = comment_count
            
            # 提取阅读数
            view_count = self._extract_view_count(soup, response.text)
            if view_count is not None:
                meta_data['view_count'] = view_count
            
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
            
            logger.info(f"解析博客文章: {title or response.url}")
            
            return item
            
        except Exception as e:
            logger.error(f"解析博客文章失败: {response.url}, 错误: {e}")
            return None
    
    def _extract_title(self, soup: BeautifulSoup) -> Optional[str]:
        """
        提取博客标题
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Optional[str]: 标题
        """
        title_selectors = [
            '.post-title h1',
            '.article-title h1',
            '.entry-title h1',
            '.blog-title h1',
            'h1.post-title',
            'h1.article-title',
            'h1.entry-title',
            '.post-title',
            '.article-title',
            '.entry-title',
            'h1',
        ]
        
        for selector in title_selectors:
            try:
                element = soup.select_one(selector)
                if element:
                    text = element.get_text(strip=True)
                    if text and len(text) > 3:
                        return text
            except Exception:
                continue
        
        if soup.title:
            return soup.title.string
        
        return None
    
    def _extract_content(self, soup: BeautifulSoup) -> Optional[str]:
        """
        提取博客内容
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Optional[str]: 内容
        """
        content_selectors = [
            '.post-content',
            '.article-content',
            '.entry-content',
            '.blog-content',
            '.post-body',
            '.article-body',
            '#post-content',
            '#article-content',
            '#entry-content',
            'article',
            '.post',
            '.article',
        ]
        
        for selector in content_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    # 移除不需要的标签
                    for tag in element([
                        'script', 'style', 'nav', 'header', 'footer',
                        'aside', 'iframe', 'noscript',
                        '.related', '.recommend', '.similar',
                        '.comment', '.comments', '#comments',
                        '.share', '.social', '.like', '.vote'
                    ]):
                        tag.decompose()
                    
                    text = element.get_text(separator='\n', strip=True)
                    if text and len(text) > 100:
                        return text
            except Exception:
                continue
        
        return None
    
    def _extract_meta(self, soup: BeautifulSoup) -> Dict[str, Any]:
        """
        提取元数据
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Dict: 元数据
        """
        meta_data = {}
        
        for meta in soup.find_all('meta'):
            name = meta.get('name') or meta.get('property')
            content = meta.get('content')
            
            if name and content and len(content) < 500:
                meta_data[name] = content
        
        return meta_data
    
    def _extract_publish_time(self, soup: BeautifulSoup, url: str) -> Optional[datetime]:
        """
        提取发布时间
        
        Args:
            soup: BeautifulSoup 对象
            url: URL
            
        Returns:
            Optional[datetime]: 发布时间
        """
        # 尝试 time 标签
        time_selectors = [
            '.post-date time',
            '.article-date time',
            '.entry-date time',
            '.post-meta time',
            'time.published',
            'time[datetime]',
        ]
        
        for selector in time_selectors:
            try:
                element = soup.select_one(selector)
                if element:
                    datetime_attr = element.get('datetime')
                    if datetime_attr:
                        return self._parse_datetime(datetime_attr)
                    
                    text = element.get_text(strip=True)
                    if text:
                        return self._parse_datetime(text)
            except Exception:
                continue
        
        # 尝试 meta 标签
        meta_selectors = [
            'meta[property="article:published_time"]',
            'meta[name="pubdate"]',
            'meta[name="date"]',
            'meta[property="og:published_time"]',
        ]
        
        for selector in meta_selectors:
            meta = soup.select_one(selector)
            if meta:
                content = meta.get('content')
                if content:
                    return self._parse_datetime(content)
        
        # 从 URL 提取
        from spiders.news_spider import NewsSpider
        # 使用新闻爬虫的日期提取方法
        date_patterns = [
            r'/(\d{4})/(\d{2})/(\d{2})/',
            r'/(\d{4})(\d{2})(\d{2})/',
        ]
        
        for pattern in date_patterns:
            match = re.search(pattern, url)
            if match:
                try:
                    dt = datetime(int(match.group(1)), int(match.group(2)), int(match.group(3)))
                    if 2000 <= dt.year <= datetime.now().year:
                        return dt
                except Exception:
                    continue
        
        return None
    
    def _parse_datetime(self, date_str: str) -> Optional[datetime]:
        """
        解析日期时间
        
        Args:
            date_str: 日期字符串
            
        Returns:
            Optional[datetime]: 日期对象
        """
        if not date_str:
            return None
        
        date_str = date_str.strip().replace('Z', '+00:00')
        
        formats = [
            '%Y-%m-%dT%H:%M:%S%z',
            '%Y-%m-%dT%H:%M:%S',
            '%Y-%m-%d %H:%M:%S',
            '%Y-%m-%d %H:%M',
            '%Y-%m-%d',
            '%Y/%m/%d %H:%M:%S',
            '%Y/%m/%d',
            '%Y年%m月%d日 %H:%M',
            '%Y年%m月%d日',
        ]
        
        for fmt in formats:
            try:
                return datetime.strptime(date_str, fmt)
            except Exception:
                continue
        
        try:
            from dateutil import parser
            return parser.parse(date_str, fuzzy=True)
        except Exception:
            pass
        
        return None
    
    def _extract_blogger(self, soup: BeautifulSoup) -> Optional[Dict[str, str]]:
        """
        提取博主信息
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            Optional[Dict]: 博主信息
        """
        blogger = {}
        
        # 尝试选择器
        blogger_selectors = [
            '.post-author',
            '.article-author',
            '.entry-author',
            '.blogger',
            '.author-info',
            '#author',
        ]
        
        for selector in blogger_selectors:
            try:
                element = soup.select_one(selector)
                if element:
                    name = element.get_text(strip=True)
                    if name and len(name) < 50:
                        for prefix in ['作者：', '作者:', '博主：', '博主:']:
                            if name.startswith(prefix):
                                name = name[len(prefix):].strip()
                        blogger['name'] = name
                        
                        # 尝试提取链接
                        a_tag = element.find('a')
                        if a_tag and a_tag.get('href'):
                            blogger['url'] = a_tag.get('href')
                        
                        return blogger
            except Exception:
                continue
        
        # 尝试 meta 标签
        meta_author = soup.find('meta', {'name': 'author'})
        if meta_author:
            content = meta_author.get('content')
            if content:
                return {'name': content}
        
        return None if not blogger else blogger
    
    def _extract_tags(self, soup: BeautifulSoup) -> List[str]:
        """
        提取标签
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            List[str]: 标签列表
        """
        tags = set()
        
        # 尝试选择器
        tag_selectors = [
            '.post-tags a',
            '.article-tags a',
            '.entry-tags a',
            '.tags a',
            '.tag-cloud a',
            '[rel="tag"]',
        ]
        
        for selector in tag_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    text = element.get_text(strip=True)
                    if text and len(text) < 30:
                        # 移除标签前缀
                        for prefix in ['标签：', '标签:']:
                            if text.startswith(prefix):
                                text = text[len(prefix):].strip()
                        if text:
                            tags.add(text)
            except Exception:
                continue
        
        return list(tags)
    
    def _extract_categories(self, soup: BeautifulSoup) -> List[str]:
        """
        提取分类
        
        Args:
            soup: BeautifulSoup 对象
            
        Returns:
            List[str]: 分类列表
        """
        categories = set()
        
        # 尝试选择器
        category_selectors = [
            '.post-categories a',
            '.article-categories a',
            '.entry-categories a',
            '.categories a',
            '.category a',
            '[rel="category"]',
        ]
        
        for selector in category_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    text = element.get_text(strip=True)
                    if text and len(text) < 50:
                        for prefix in ['分类：', '分类:']:
                            if text.startswith(prefix):
                                text = text[len(prefix):].strip()
                        if text:
                            categories.add(text)
            except Exception:
                continue
        
        return list(categories)
    
    def _extract_comment_count(self, soup: BeautifulSoup, text: str) -> Optional[int]:
        """
        提取评论数
        
        Args:
            soup: BeautifulSoup 对象
            text: 原始文本
            
        Returns:
            Optional[int]: 评论数
        """
        # 尝试选择器
        comment_selectors = [
            '.comment-count',
            '.comments-count',
            '.post-comments',
            '#comment-count',
            '[href*="comment"]',
        ]
        
        for selector in comment_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    element_text = element.get_text()
                    numbers = re.findall(r'\d+', element_text)
                    if numbers:
                        return int(numbers[0])
            except Exception:
                continue
        
        # 尝试从文本匹配
        patterns = [
            r'(\d+)\s*评论',
            r'评论\s*[:：]?\s*(\d+)',
            r'(\d+)\s*comments?',
            r'comments?\s*[:：]?\s*(\d+)',
        ]
        
        for pattern in patterns:
            matches = re.findall(pattern, text, re.IGNORECASE)
            for match in matches:
                if match:
                    return int(match)
        
        return None
    
    def _extract_view_count(self, soup: BeautifulSoup, text: str) -> Optional[int]:
        """
        提取阅读数/浏览量
        
        Args:
            soup: BeautifulSoup 对象
            text: 原始文本
            
        Returns:
            Optional[int]: 阅读数
        """
        # 尝试选择器
        view_selectors = [
            '.view-count',
            '.views-count',
            '.post-views',
            '.read-count',
            '.page-views',
            '#view-count',
        ]
        
        for selector in view_selectors:
            try:
                elements = soup.select(selector)
                for element in elements:
                    element_text = element.get_text()
                    numbers = re.findall(r'\d+', element_text.replace(',', '').replace('.', ''))
                    if numbers:
                        return int(numbers[0])
            except Exception:
                continue
        
        # 尝试从文本匹配
        patterns = [
            r'(\d+)\s*阅读',
            r'阅读\s*[:：]?\s*(\d+)',
            r'(\d+)\s*浏览',
            r'浏览\s*[:：]?\s*(\d+)',
            r'(\d+)\s*views?',
            r'views?\s*[:：]?\s*(\d+)',
            r'(\d+)\s*次阅读',
            r'阅读量\s*[:：]?\s*(\d+)',
        ]
        
        for pattern in patterns:
            matches = re.findall(pattern, text, re.IGNORECASE)
            for match in matches:
                if match:
                    return int(match)
        
        return None
    
    def _is_article_page(self, url: str) -> bool:
        """
        判断是否为文章页
        
        Args:
            url: URL
            
        Returns:
            bool: 是否为文章页
        """
        for pattern in self.article_url_patterns:
            if re.search(pattern, url):
                return True
        
        # 检查路径深度
        parsed = urlparse(url)
        path = parsed.path
        path_parts = [p for p in path.split('/') if p]
        
        # 排除列表页特征
        list_keywords = ['list', 'category', 'archive', 'tag', 'page', 'index', 'search']
        for part in path_parts:
            if part.lower() in list_keywords:
                return False
        
        # 如果路径中有 HTML 文件，可能是文章页
        if path.endswith('.html') or path.endswith('.htm'):
            return True
        
        # 如果路径较深
        if len(path_parts) >= 3:
            return True
        
        return False
