"""
多源网络爬虫聚合采集框架 - 通用工具函数模块

功能：
1. 随机延迟函数（用于防封禁）
2. User-Agent 生成器
3. 域名提取函数
4. HTML 清理函数
5. 字符串截断函数
6. MD5 计算函数

作者：爬虫框架开发团队
版本：1.0.0
"""

import hashlib
import random
import re
import time
from typing import List, Optional
from urllib.parse import urlparse

from config.settings import settings


def random_delay(min_delay: Optional[float] = None, max_delay: Optional[float] = None):
    """
    随机延迟函数
    
    用于在请求之间添加随机延迟，防止被目标网站封禁
    
    Args:
        min_delay: 最小延迟（秒），默认使用配置中的 download_delay
        max_delay: 最大延迟（秒），默认使用 min_delay + random_delay_range
    """
    base_delay = min_delay if min_delay is not None else settings.crawler.download_delay
    range_delay = max_delay - base_delay if max_delay is not None else settings.crawler.random_delay_range
    
    actual_delay = base_delay + random.uniform(0, range_delay)
    time.sleep(actual_delay)


def generate_user_agent() -> str:
    """
    生成随机 User-Agent
    
    从常见的浏览器 User-Agent 列表中随机选择一个
    
    Returns:
        str: 随机 User-Agent 字符串
    """
    user_agents = [
        # Chrome
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36',
        
        # Firefox
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:120.0) Gecko/20100101 Firefox/120.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:121.0) Gecko/20100101 Firefox/121.0',
        
        # Safari
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15',
        
        # Edge
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36 Edg/119.0.0.0',
    ]
    
    return random.choice(user_agents)


def extract_domain(url: str) -> str:
    """
    从 URL 中提取域名
    
    Args:
        url: 完整 URL
        
    Returns:
        str: 域名（不包含协议和端口）
    """
    try:
        parsed = urlparse(url)
        domain = parsed.netloc
        
        # 移除端口号
        if ':' in domain:
            domain = domain.split(':')[0]
        
        # 移除 www 前缀
        if domain.startswith('www.'):
            domain = domain[4:]
        
        return domain
    except Exception:
        return url


def clean_html(html: str, remove_tags: bool = True, trim_whitespace: bool = True) -> str:
    """
    清理 HTML 内容
    
    Args:
        html: 原始 HTML 字符串
        remove_tags: 是否移除 HTML 标签
        trim_whitespace: 是否修剪空白字符
        
    Returns:
        str: 清理后的文本
    """
    if not html:
        return ''
    
    text = html
    
    # 移除 script 和 style 标签及其内容
    text = re.sub(r'<script[^>]*>.*?</script>', '', text, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r'<style[^>]*>.*?</style>', '', text, flags=re.DOTALL | re.IGNORECASE)
    
    # 移除 HTML 标签
    if remove_tags:
        text = re.sub(r'<[^>]+>', ' ', text)
    
    # 替换 HTML 实体
    text = re.sub(r'&nbsp;', ' ', text)
    text = re.sub(r'&amp;', '&', text)
    text = re.sub(r'&lt;', '<', text)
    text = re.sub(r'&gt;', '>', text)
    text = re.sub(r'&quot;', '"', text)
    text = re.sub(r'&#39;', "'", text)
    
    # 修剪空白字符
    if trim_whitespace:
        # 替换多个空白字符为单个空格
        text = re.sub(r'\s+', ' ', text)
        # 去除首尾空白
        text = text.strip()
    
    return text


def truncate_string(s: str, max_length: int, suffix: str = '...') -> str:
    """
    截断字符串到指定长度
    
    Args:
        s: 原始字符串
        max_length: 最大长度（包含后缀）
        suffix: 截断后缀
        
    Returns:
        str: 截断后的字符串
    """
    if not s:
        return ''
    
    if len(s) <= max_length:
        return s
    
    suffix_length = len(suffix)
    if max_length <= suffix_length:
        return suffix
    
    return s[:max_length - suffix_length] + suffix


def calculate_md5(content: str) -> str:
    """
    计算内容的 MD5 哈希值
    
    Args:
        content: 要计算的内容字符串
        
    Returns:
        str: 32 位 MD5 哈希值
    """
    if not content:
        return ''
    
    return hashlib.md5(content.encode('utf-8')).hexdigest()


def generate_headers(custom_headers: Optional[dict] = None) -> dict:
    """
    生成请求头
    
    包含随机的 User-Agent 和其他常见请求头
    
    Args:
        custom_headers: 自定义请求头，会覆盖默认值
        
    Returns:
        dict: 请求头字典
    """
    default_headers = {
        'User-Agent': generate_user_agent(),
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8,en-US;q=0.7',
        'Accept-Encoding': 'gzip, deflate, br',
        'Connection': 'keep-alive',
        'Upgrade-Insecure-Requests': '1',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
    }
    
    if custom_headers:
        default_headers.update(custom_headers)
    
    return default_headers


def is_valid_url(url: str) -> bool:
    """
    检查 URL 是否有效
    
    Args:
        url: 要检查的 URL
        
    Returns:
        bool: URL 是否有效
    """
    if not url:
        return False
    
    try:
        parsed = urlparse(url)
        return all([parsed.scheme, parsed.netloc])
    except Exception:
        return False


def normalize_url(url: str, base_url: Optional[str] = None) -> str:
    """
    标准化 URL
    
    处理相对 URL，移除片段标识符等
    
    Args:
        url: 原始 URL
        base_url: 基础 URL（用于处理相对 URL）
        
    Returns:
        str: 标准化后的 URL
    """
    from urllib.parse import urljoin, urlparse, urlunparse
    
    if not url:
        return ''
    
    # 处理相对 URL
    if base_url and not url.startswith(('http://', 'https://')):
        url = urljoin(base_url, url)
    
    # 移除片段标识符
    parsed = urlparse(url)
    normalized = urlunparse((
        parsed.scheme,
        parsed.netloc,
        parsed.path,
        parsed.params,
        parsed.query,
        ''  # 移除 fragment
    ))
    
    return normalized
