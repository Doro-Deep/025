"""
多源网络爬虫聚合采集框架 - 请求调度器模块

功能：
1. HTTP 请求封装
2. 异步请求发送
3. 代理自动轮换
4. 重试机制
5. 防封禁策略
6. 请求限流

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, Callable
from urllib.parse import urlparse

import aiohttp
from aiohttp import ClientTimeout, ClientSession, ClientResponse

from config.settings import settings
from core.proxy_manager import get_proxy_manager, ProxyManager
from database.models import ProxyIP
from utils.helpers import generate_headers, random_delay
from utils.logger import get_logger


logger = get_logger('request_scheduler')


@dataclass
class Request:
    """
    请求对象
    
    封装单个 HTTP 请求的所有参数
    """
    
    url: str
    method: str = 'GET'
    headers: Optional[Dict[str, str]] = None
    params: Optional[Dict[str, Any]] = None
    data: Optional[Dict[str, Any]] = None
    json: Optional[Dict[str, Any]] = None
    timeout: Optional[int] = None
    proxy: Optional[str] = None
    allow_redirects: bool = True
    max_redirects: int = 5
    
    # 元数据
    meta: Dict[str, Any] = field(default_factory=dict)
    retry_count: int = 0
    created_at: datetime = field(default_factory=datetime.utcnow)
    
    # 回调函数
    callback: Optional[Callable] = None
    errback: Optional[Callable] = None
    
    def __post_init__(self):
        if self.headers is None:
            self.headers = generate_headers()
        
        if self.timeout is None:
            self.timeout = settings.crawler.request_timeout


@dataclass
class Response:
    """
    响应对象
    
    封装 HTTP 响应的所有信息
    """
    
    url: str
    status: int
    headers: Dict[str, str] = field(default_factory=dict)
    text: Optional[str] = None
    content: Optional[bytes] = None
    json_data: Optional[Dict[str, Any]] = None
    
    # 请求信息
    request: Optional[Request] = None
    proxy_used: Optional[str] = None
    response_time: float = 0.0
    
    # 元数据
    meta: Dict[str, Any] = field(default_factory=dict)
    received_at: datetime = field(default_factory=datetime.utcnow)
    
    @property
    def ok(self) -> bool:
        """
        检查响应是否成功（状态码 200-299）
        
        Returns:
            bool: 是否成功
        """
        return 200 <= self.status < 300
    
    @property
    def is_redirect(self) -> bool:
        """
        检查是否为重定向响应
        
        Returns:
            bool: 是否为重定向
        """
        return 300 <= self.status < 400
    
    @property
    def is_client_error(self) -> bool:
        """
        检查是否为客户端错误
        
        Returns:
            bool: 是否为客户端错误
        """
        return 400 <= self.status < 500
    
    @property
    def is_server_error(self) -> bool:
        """
        检查是否为服务器错误
        
        Returns:
            bool: 是否为服务器错误
        """
        return 500 <= self.status < 600


class RequestScheduler:
    """
    请求调度器
    
    负责管理异步 HTTP 请求，包括代理轮换、重试、限流等
    """
    
    def __init__(self):
        self.config = settings.crawler
        self.anti_ban_config = settings.anti_ban
        self.proxy_manager: ProxyManager = get_proxy_manager()
        
        # 请求统计
        self._total_requests: int = 0
        self._successful_requests: int = 0
        self._failed_requests: int = 0
        
        # 站点请求计数（用于限流）
        self._site_request_counts: Dict[str, Dict] = {}
        
        # 封禁检测状态
        self._ban_detected: Dict[str, bool] = {}
        self._ban_wait_until: Dict[str, datetime] = {}
    
    async def fetch(self, request: Request) -> Response:
        """
        发送单个请求
        
        Args:
            request: 请求对象
            
        Returns:
            Response: 响应对象
        """
        domain = self._extract_domain(request.url)
        
        # 检查是否需要等待（防封禁）
        await self._check_ban_wait(domain)
        
        # 自动降速
        if self.anti_ban_config.enable_auto_throttle:
            await self._apply_throttle(domain)
        
        # 添加随机延迟
        if self.anti_ban_config.enable_anti_ban:
            random_delay()
        
        # 尝试获取代理
        proxy_obj = None
        if self.proxy_manager.config.enable_proxy:
            proxy_obj = self.proxy_manager.get_proxy()
            if proxy_obj:
                request.proxy = proxy_obj.get_proxy_url()
        
        # 记录站点请求
        self._record_site_request(domain)
        
        start_time = time.time()
        try:
            timeout = ClientTimeout(
                total=request.timeout,
                connect=settings.crawler.connect_timeout
            )
            
            async with ClientSession(timeout=timeout) as session:
                response = await self._make_request(session, request, proxy_obj)
                response_time = time.time() - start_time
                response.response_time = response_time
                response.request = request
                response.proxy_used = request.proxy
                
                # 检查是否被封禁
                self._check_for_ban(response, domain)
                
                # 记录成功
                self._total_requests += 1
                self._successful_requests += 1
                
                # 记录代理成功
                if proxy_obj:
                    self.proxy_manager.record_proxy_success(proxy_obj, response_time)
                
                logger.debug(f"请求成功: {request.url} (状态码: {response.status}, 耗时: {response_time:.2f}s)")
                
                # 执行回调
                if request.callback:
                    try:
                        request.callback(response)
                    except Exception as e:
                        logger.error(f"回调函数执行失败: {e}")
                
                return response
                
        except Exception as e:
            response_time = time.time() - start_time
            self._total_requests += 1
            self._failed_requests += 1
            
            logger.warning(f"请求失败: {request.url}, 错误: {e}")
            
            # 记录代理失败
            if proxy_obj:
                self.proxy_manager.record_proxy_failure(proxy_obj, str(e))
            
            # 创建错误响应
            error_response = Response(
                url=request.url,
                status=0,
                text=str(e),
                request=request,
                proxy_used=request.proxy,
                response_time=response_time
            )
            
            # 执行错误回调
            if request.errback:
                try:
                    request.errback(error_response, e)
                except Exception as cb_e:
                    logger.error(f"错误回调函数执行失败: {cb_e}")
            
            # 尝试重试
            if request.retry_count < self.config.max_retries:
                return await self._retry_request(request, e)
            
            raise
    
    async def _make_request(self, session: ClientSession, request: Request,
                            proxy_obj: Optional[ProxyIP]) -> Response:
        """
        执行实际的 HTTP 请求
        
        Args:
            session: aiohttp 会话
            request: 请求对象
            proxy_obj: 代理对象
            
        Returns:
            Response: 响应对象
        """
        kwargs = {
            'headers': request.headers,
            'allow_redirects': request.allow_redirects,
            'max_redirects': request.max_redirects,
        }
        
        if request.params:
            kwargs['params'] = request.params
        
        if request.data:
            kwargs['data'] = request.data
        
        if request.json:
            kwargs['json'] = request.json
        
        if request.proxy:
            kwargs['proxy'] = request.proxy
        
        method = request.method.upper()
        
        async with session.request(method, request.url, **kwargs) as resp:
            # 读取响应内容
            content = await resp.read()
            text = await resp.text(errors='replace')
            
            # 尝试解析 JSON
            json_data = None
            if 'application/json' in resp.headers.get('Content-Type', ''):
                try:
                    json_data = await resp.json()
                except Exception:
                    pass
            
            # 转换响应头
            headers = {k: v for k, v in resp.headers.items()}
            
            return Response(
                url=str(resp.url),
                status=resp.status,
                headers=headers,
                text=text,
                content=content,
                json_data=json_data,
                meta=request.meta
            )
    
    async def _retry_request(self, request: Request, exception: Exception) -> Response:
        """
        重试请求
        
        Args:
            request: 原始请求对象
            exception: 导致重试的异常
            
        Returns:
            Response: 重试后的响应
        """
        request.retry_count += 1
        
        # 计算退避延迟
        delay = self.config.retry_delay * (self.config.retry_backoff_factor ** (request.retry_count - 1))
        
        logger.info(f"请求重试 ({request.retry_count}/{self.config.max_retries}): "
                   f"{request.url}, 延迟 {delay:.2f}s")
        
        await asyncio.sleep(delay)
        
        # 如果启用 User-Agent 轮换，更新请求头
        if self.anti_ban_config.enable_user_agent_rotation:
            request.headers = generate_headers()
        
        # 清除旧代理，让系统重新选择
        request.proxy = None
        
        return await self.fetch(request)
    
    async def fetch_many(self, requests: List[Request],
                          max_concurrent: Optional[int] = None) -> List[Response]:
        """
        并发发送多个请求
        
        Args:
            requests: 请求对象列表
            max_concurrent: 最大并发数，默认使用配置值
            
        Returns:
            List[Response]: 响应对象列表
        """
        if max_concurrent is None:
            max_concurrent = self.config.max_concurrent_requests
        
        # 创建信号量控制并发
        semaphore = asyncio.Semaphore(max_concurrent)
        
        async def fetch_with_semaphore(request: Request) -> Response:
            async with semaphore:
                return await self.fetch(request)
        
        # 并发执行所有请求
        tasks = [fetch_with_semaphore(req) for req in requests]
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        
        # 处理异常
        results = []
        for resp, req in zip(responses, requests):
            if isinstance(resp, Exception):
                logger.error(f"请求处理异常: {req.url}, 错误: {resp}")
                results.append(Response(
                    url=req.url,
                    status=0,
                    text=str(resp),
                    request=req
                ))
            else:
                results.append(resp)
        
        return results
    
    def _extract_domain(self, url: str) -> str:
        """
        从 URL 提取域名
        
        Args:
            url: URL 字符串
            
        Returns:
            str: 域名
        """
        try:
            parsed = urlparse(url)
            domain = parsed.netloc
            if ':' in domain:
                domain = domain.split(':')[0]
            return domain
        except Exception:
            return url
    
    def _record_site_request(self, domain: str):
        """
        记录站点请求
        
        Args:
            domain: 站点域名
        """
        now = datetime.utcnow()
        
        if domain not in self._site_request_counts:
            self._site_request_counts[domain] = {
                'count': 0,
                'last_request': now,
                'total_requests': 0,
                'window_start': now
            }
        
        self._site_request_counts[domain]['count'] += 1
        self._site_request_counts[domain]['total_requests'] += 1
        self._site_request_counts[domain]['last_request'] = now
    
    async def _check_ban_wait(self, domain: str):
        """
        检查是否需要等待（由于被封禁）
        
        Args:
            domain: 站点域名
        """
        if domain in self._ban_wait_until:
            wait_until = self._ban_wait_until[domain]
            now = datetime.utcnow()
            
            if now < wait_until:
                wait_seconds = (wait_until - now).total_seconds()
                logger.warning(f"站点 {domain} 被封禁，等待 {wait_seconds:.0f} 秒...")
                await asyncio.sleep(wait_seconds)
                
                # 清除等待状态
                del self._ban_wait_until[domain]
                self._ban_detected[domain] = False
    
    async def _apply_throttle(self, domain: str):
        """
        应用自动降速
        
        Args:
            domain: 站点域名
        """
        if domain not in self._site_request_counts:
            return
        
        site_data = self._site_request_counts[domain]
        now = datetime.utcnow()
        
        # 计算时间窗口内的请求速率
        window_seconds = (now - site_data['window_start']).total_seconds()
        
        if window_seconds > 60:  # 每分钟重置窗口
            site_data['count'] = 0
            site_data['window_start'] = now
            return
        
        if window_seconds > 0:
            requests_per_second = site_data['count'] / window_seconds
            
            # 如果请求速率超过阈值，添加延迟
            # 阈值 = 最大并发数 / 10（保守估计）
            threshold = self.config.max_concurrent_per_site / 10
            
            if requests_per_second > threshold:
                delay = (requests_per_second / threshold) * 0.5
                logger.debug(f"自动降速: 延迟 {delay:.2f}s")
                await asyncio.sleep(delay)
    
    def _check_for_ban(self, response: Response, domain: str):
        """
        检查响应是否表示被封禁
        
        Args:
            response: 响应对象
            domain: 站点域名
        """
        if not self.anti_ban_config.enable_anti_ban:
            return
        
        ban_detected = False
        
        # 检查状态码
        if response.status in self.anti_ban_config.ban_detection_codes:
            ban_detected = True
            logger.warning(f"检测到封禁状态码: {response.status}")
        
        # 检查响应内容中的关键词
        if response.text:
            text_lower = response.text.lower()
            for keyword in self.anti_ban_config.ban_detection_keywords:
                if keyword.lower() in text_lower:
                    ban_detected = True
                    logger.warning(f"检测到封禁关键词: '{keyword}'")
                    break
        
        if ban_detected:
            self._ban_detected[domain] = True
            self._ban_wait_until[domain] = datetime.utcnow() + timedelta(
                seconds=self.anti_ban_config.ban_wait_time
            )
            logger.error(f"站点 {domain} 检测到封禁，将等待 {self.anti_ban_config.ban_wait_time} 秒")
    
    def get_stats(self) -> Dict[str, Any]:
        """
        获取请求调度器统计信息
        
        Returns:
            Dict: 统计信息
        """
        success_rate = 0.0
        if self._total_requests > 0:
            success_rate = (self._successful_requests / self._total_requests) * 100
        
        return {
            'total_requests': self._total_requests,
            'successful_requests': self._successful_requests,
            'failed_requests': self._failed_requests,
            'success_rate': round(success_rate, 2),
            'ban_detected_sites': list(self._ban_detected.keys()),
            'site_stats': {
                domain: {
                    'total_requests': data['total_requests'],
                    'last_request': data['last_request']
                }
                for domain, data in self._site_request_counts.items()
            }
        }
    
    def reset_stats(self):
        """
        重置统计信息
        """
        self._total_requests = 0
        self._successful_requests = 0
        self._failed_requests = 0
        self._site_request_counts.clear()
        self._ban_detected.clear()
        self._ban_wait_until.clear()


# 便捷函数
async def get(url: str, **kwargs) -> Response:
    """
    发送 GET 请求的便捷函数
    
    Args:
        url: 请求 URL
        **kwargs: 其他请求参数
        
    Returns:
        Response: 响应对象
    """
    request = Request(url=url, method='GET', **kwargs)
    scheduler = RequestScheduler()
    return await scheduler.fetch(request)


async def post(url: str, **kwargs) -> Response:
    """
    发送 POST 请求的便捷函数
    
    Args:
        url: 请求 URL
        **kwargs: 其他请求参数
        
    Returns:
        Response: 响应对象
    """
    request = Request(url=url, method='POST', **kwargs)
    scheduler = RequestScheduler()
    return await scheduler.fetch(request)
