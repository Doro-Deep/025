"""
多源网络爬虫聚合采集框架 - 代理池管理模块

功能：
1. 代理获取（API/文件/手动）
2. 代理健康检查
3. 代理轮换策略
4. 代理使用统计
5. 失败代理冷却机制

作者：爬虫框架开发团队
版本：1.0.0
"""

import asyncio
import random
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from urllib.parse import urlparse

import aiohttp
from sqlalchemy.orm import Session

from config.settings import settings
from database.models import ProxyIP, ProxyStatus
from database.session import get_session
from utils.logger import get_logger


logger = get_logger('proxy_manager')


class ProxyManager:
    """
    代理管理器
    
    负责代理池的管理、获取、健康检查和轮换
    """
    
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        
        self.config = settings.proxy
        self._proxies: List[ProxyIP] = []
        self._last_health_check: Optional[datetime] = None
        self._current_index = 0
        
        # 如果启用代理，初始化代理池
        if self.config.enable_proxy:
            self._initialize_proxy_pool()
        
        self._initialized = True
    
    def _initialize_proxy_pool(self):
        """
        初始化代理池
        """
        logger.info("初始化代理池...")
        
        with get_session() as session:
            # 从数据库加载可用代理
            self._proxies = session.query(ProxyIP).filter(
                ProxyIP.status == ProxyStatus.AVAILABLE.value,
                ProxyIP.is_deleted == False
            ).all()
        
        logger.info(f"已加载 {len(self._proxies)} 个可用代理")
        
        # 如果没有可用代理，尝试从配置的来源获取
        if not self._proxies:
            asyncio.run(self._fetch_proxies())
    
    async def _fetch_proxies(self):
        """
        从配置的来源获取代理
        """
        if self.config.proxy_source == 'api' and self.config.proxy_api_url:
            await self._fetch_from_api()
        elif self.config.proxy_source == 'file' and self.config.proxy_file_path:
            await self._fetch_from_file()
    
    async def _fetch_from_api(self):
        """
        从 API 获取代理
        """
        if not self.config.proxy_api_url:
            logger.warning("代理 API URL 未配置")
            return
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    self.config.proxy_api_url,
                    timeout=aiohttp.ClientTimeout(total=10)
                ) as response:
                    if response.status == 200:
                        data = await response.json()
                        proxies = self._parse_api_response(data)
                        await self._add_proxies(proxies)
                        logger.info(f"从 API 获取了 {len(proxies)} 个代理")
        except Exception as e:
            logger.error(f"从 API 获取代理失败: {e}")
    
    async def _fetch_from_file(self):
        """
        从文件获取代理
        """
        if not self.config.proxy_file_path:
            logger.warning("代理文件路径未配置")
            return
        
        try:
            proxies = []
            with open(self.config.proxy_file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    
                    # 解析代理格式: ip:port 或 type://ip:port 或 type://user:pass@ip:port
                    proxy = self._parse_proxy_line(line)
                    if proxy:
                        proxies.append(proxy)
            
            await self._add_proxies(proxies)
            logger.info(f"从文件获取了 {len(proxies)} 个代理")
        except Exception as e:
            logger.error(f"从文件获取代理失败: {e}")
    
    def _parse_proxy_line(self, line: str) -> Optional[Dict[str, Any]]:
        """
        解析代理行
        
        支持的格式：
        - 127.0.0.1:8080
        - http://127.0.0.1:8080
        - http://user:pass@127.0.0.1:8080
        
        Args:
            line: 代理行字符串
            
        Returns:
            Optional[Dict]: 代理信息字典
        """
        try:
            # 如果没有协议，添加默认协议
            if '://' not in line:
                line = f"{self.config.proxy_type}://{line}"
            
            parsed = urlparse(line)
            
            proxy = {
                'ip': parsed.hostname,
                'port': parsed.port or 8080,
                'proxy_type': parsed.scheme or self.config.proxy_type,
            }
            
            if parsed.username:
                proxy['username'] = parsed.username
            if parsed.password:
                proxy['password'] = parsed.password
            
            return proxy
        except Exception:
            return None
    
    def _parse_api_response(self, data: Any) -> List[Dict[str, Any]]:
        """
        解析 API 响应
        
        支持常见的代理 API 响应格式
        
        Args:
            data: API 响应数据
            
        Returns:
            List[Dict]: 代理信息列表
        """
        proxies = []
        
        # 尝试不同的响应格式
        if isinstance(data, list):
            for item in data:
                proxy = self._parse_api_item(item)
                if proxy:
                    proxies.append(proxy)
        elif isinstance(data, dict):
            # 可能包含 data 字段
            if 'data' in data and isinstance(data['data'], list):
                for item in data['data']:
                    proxy = self._parse_api_item(item)
                    if proxy:
                        proxies.append(proxy)
            elif 'proxies' in data and isinstance(data['proxies'], list):
                for item in data['proxies']:
                    proxy = self._parse_api_item(item)
                    if proxy:
                        proxies.append(proxy)
        
        return proxies
    
    def _parse_api_item(self, item: Any) -> Optional[Dict[str, Any]]:
        """
        解析单个 API 代理项
        
        Args:
            item: API 返回的单个代理项
            
        Returns:
            Optional[Dict]: 代理信息字典
        """
        if isinstance(item, str):
            return self._parse_proxy_line(item)
        
        if isinstance(item, dict):
            proxy = {}
            
            # 尝试不同的字段名
            ip = item.get('ip') or item.get('host')
            port = item.get('port')
            proxy_type = item.get('type') or item.get('proxy_type') or self.config.proxy_type
            
            if ip and port:
                proxy = {
                    'ip': ip,
                    'port': int(port),
                    'proxy_type': proxy_type,
                }
                
                if 'username' in item:
                    proxy['username'] = item['username']
                if 'password' in item:
                    proxy['password'] = item['password']
                
                return proxy
        
        return None
    
    async def _add_proxies(self, proxies: List[Dict[str, Any]]):
        """
        添加代理到数据库和内存
        
        Args:
            proxies: 代理信息列表
        """
        with get_session() as session:
            for proxy_data in proxies:
                # 检查是否已存在
                existing = session.query(ProxyIP).filter(
                    ProxyIP.ip == proxy_data['ip'],
                    ProxyIP.port == proxy_data['port']
                ).first()
                
                if existing:
                    # 更新现有代理
                    existing.status = ProxyStatus.TESTING.value
                    existing.proxy_type = proxy_data.get('proxy_type', self.config.proxy_type)
                    if 'username' in proxy_data:
                        existing.username = proxy_data['username']
                    if 'password' in proxy_data:
                        existing.password = proxy_data['password']
                else:
                    # 创建新代理
                    proxy = ProxyIP(
                        ip=proxy_data['ip'],
                        port=proxy_data['port'],
                        proxy_type=proxy_data.get('proxy_type', self.config.proxy_type),
                        username=proxy_data.get('username'),
                        password=proxy_data.get('password'),
                        status=ProxyStatus.TESTING.value,
                        source=self.config.proxy_source
                    )
                    session.add(proxy)
            
            session.commit()
        
        # 健康检查
        await self._health_check()
    
    async def _health_check(self):
        """
        对所有代理进行健康检查
        """
        logger.info("开始代理健康检查...")
        
        with get_session() as session:
            proxies = session.query(ProxyIP).filter(
                ProxyIP.is_deleted == False
            ).all()
            
            if not proxies:
                logger.info("没有代理需要检查")
                return
            
            # 并发检查
            tasks = [self._check_proxy_health(proxy) for proxy in proxies]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # 更新代理状态
            for proxy, result in zip(proxies, results):
                if isinstance(result, Exception):
                    proxy.status = ProxyStatus.UNAVAILABLE.value
                    proxy.status_reason = str(result)[:500]
                elif result is True:
                    proxy.status = ProxyStatus.AVAILABLE.value
                    proxy.status_reason = None
                else:
                    proxy.status = ProxyStatus.UNAVAILABLE.value
            
            # 更新内存中的代理列表
            session.commit()
            self._proxies = [p for p in proxies if p.status == ProxyStatus.AVAILABLE.value]
            self._last_health_check = datetime.utcnow()
            
            logger.info(f"健康检查完成，可用代理: {len(self._proxies)}")
    
    async def _check_proxy_health(self, proxy: ProxyIP) -> bool:
        """
        检查单个代理的健康状态
        
        Args:
            proxy: 代理对象
            
        Returns:
            bool: 代理是否可用
        """
        try:
            timeout = aiohttp.ClientTimeout(total=self.config.proxy_check_timeout)
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                proxy_url = proxy.get_proxy_url()
                
                start_time = asyncio.get_event_loop().time()
                
                async with session.get(
                    self.config.proxy_check_url,
                    proxy=proxy_url,
                    timeout=timeout
                ) as response:
                    response_time = asyncio.get_event_loop().time() - start_time
                    
                    if response.status == 200:
                        proxy.last_response_time = response_time
                        proxy.last_checked_at = datetime.utcnow()
                        
                        # 更新平均响应时间
                        if proxy.avg_response_time is None:
                            proxy.avg_response_time = response_time
                        else:
                            proxy.avg_response_time = (proxy.avg_response_time * 0.7 + response_time * 0.3)
                        
                        return True
                    
                    return False
        except Exception as e:
            logger.debug(f"代理 {proxy.ip}:{proxy.port} 检查失败: {e}")
            return False
    
    def get_proxy(self) -> Optional[ProxyIP]:
        """
        获取一个可用代理
        
        根据配置的轮换策略选择代理
        
        Returns:
            Optional[ProxyIP]: 代理对象，如果没有可用代理返回 None
        """
        if not self.config.enable_proxy:
            return None
        
        # 检查是否需要进行健康检查
        if self._should_health_check():
            asyncio.run(self._health_check())
        
        # 过滤掉冷却中的代理
        now = datetime.utcnow()
        available_proxies = [
            p for p in self._proxies
            if (p.cooldown_until is None or p.cooldown_until <= now)
        ]
        
        if not available_proxies:
            logger.warning("没有可用的代理")
            return None
        
        # 根据轮换策略选择
        strategy = self.config.proxy_rotation_strategy
        
        if strategy == 'round_robin':
            proxy = self._round_robin_select(available_proxies)
        elif strategy == 'weighted':
            proxy = self._weighted_select(available_proxies)
        else:  # random
            proxy = random.choice(available_proxies)
        
        # 检查使用次数限制
        if self.config.max_proxy_usage > 0:
            with get_session() as session:
                db_proxy = session.query(ProxyIP).get(proxy.id)
                if db_proxy and db_proxy.total_usage >= self.config.max_proxy_usage:
                    db_proxy.status = ProxyStatus.UNAVAILABLE.value
                    session.commit()
                    return self.get_proxy()
        
        return proxy
    
    def _round_robin_select(self, proxies: List[ProxyIP]) -> ProxyIP:
        """
        轮询选择代理
        
        Args:
            proxies: 可用代理列表
            
        Returns:
            ProxyIP: 选中的代理
        """
        if self._current_index >= len(proxies):
            self._current_index = 0
        
        proxy = proxies[self._current_index]
        self._current_index += 1
        
        return proxy
    
    def _weighted_select(self, proxies: List[ProxyIP]) -> ProxyIP:
        """
        按权重选择代理（成功率越高权重越大）
        
        Args:
            proxies: 可用代理列表
            
        Returns:
            ProxyIP: 选中的代理
        """
        # 计算每个代理的权重
        weights = []
        for proxy in proxies:
            # 成功率 + 响应时间因素
            success_rate = proxy.get_success_rate()
            response_factor = 1.0
            if proxy.avg_response_time and proxy.avg_response_time > 0:
                response_factor = 1.0 / (proxy.avg_response_time + 0.1)
            
            weight = (success_rate + 1) * response_factor  # +1 避免 0 权重
            weights.append(weight)
        
        # 按权重随机选择
        total_weight = sum(weights)
        if total_weight == 0:
            return random.choice(proxies)
        
        r = random.uniform(0, total_weight)
        current = 0
        
        for proxy, weight in zip(proxies, weights):
            current += weight
            if current >= r:
                return proxy
        
        return random.choice(proxies)
    
    def _should_health_check(self) -> bool:
        """
        检查是否需要进行健康检查
        
        Returns:
            bool: 是否需要健康检查
        """
        if self._last_health_check is None:
            return True
        
        interval = timedelta(seconds=self.config.proxy_health_check_interval)
        return datetime.utcnow() - self._last_health_check > interval
    
    def record_proxy_success(self, proxy: ProxyIP, response_time: Optional[float] = None):
        """
        记录代理使用成功
        
        Args:
            proxy: 代理对象
            response_time: 响应时间
        """
        with get_session() as session:
            db_proxy = session.query(ProxyIP).get(proxy.id)
            if db_proxy:
                db_proxy.record_success(response_time)
                session.commit()
    
    def record_proxy_failure(self, proxy: ProxyIP, reason: str = ''):
        """
        记录代理使用失败
        
        Args:
            proxy: 代理对象
            reason: 失败原因
        """
        with get_session() as session:
            db_proxy = session.query(ProxyIP).get(proxy.id)
            if db_proxy:
                db_proxy.record_failure(reason)
                
                # 设置冷却时间
                db_proxy.cooldown_until = datetime.utcnow() + timedelta(
                    seconds=self.config.proxy_cooldown_time
                )
                
                session.commit()
            
            # 从内存列表中移除（下次健康检查时可能会恢复）
            self._proxies = [p for p in self._proxies if p.id != proxy.id]
    
    def add_proxy_manually(self, ip: str, port: int, proxy_type: str = 'http',
                            username: Optional[str] = None, password: Optional[str] = None) -> bool:
        """
        手动添加代理
        
        Args:
            ip: 代理 IP
            port: 代理端口
            proxy_type: 代理类型
            username: 用户名（可选）
            password: 密码（可选）
            
        Returns:
            bool: 是否添加成功
        """
        with get_session() as session:
            # 检查是否已存在
            existing = session.query(ProxyIP).filter(
                ProxyIP.ip == ip,
                ProxyIP.port == port
            ).first()
            
            if existing:
                logger.warning(f"代理 {ip}:{port} 已存在")
                return False
            
            proxy = ProxyIP(
                ip=ip,
                port=port,
                proxy_type=proxy_type,
                username=username,
                password=password,
                status=ProxyStatus.TESTING.value,
                source='manual'
            )
            session.add(proxy)
            session.commit()
            
            logger.info(f"已添加代理: {ip}:{port}")
            return True
    
    def get_proxy_stats(self) -> Dict[str, Any]:
        """
        获取代理池统计信息
        
        Returns:
            Dict: 统计信息
        """
        with get_session() as session:
            total = session.query(ProxyIP).filter(
                ProxyIP.is_deleted == False
            ).count()
            
            available = session.query(ProxyIP).filter(
                ProxyIP.status == ProxyStatus.AVAILABLE.value,
                ProxyIP.is_deleted == False
            ).count()
            
            unavailable = session.query(ProxyIP).filter(
                ProxyIP.status == ProxyStatus.UNAVAILABLE.value,
                ProxyIP.is_deleted == False
            ).count()
            
            cooldown = session.query(ProxyIP).filter(
                ProxyIP.status == ProxyStatus.COOLDOWN.value,
                ProxyIP.is_deleted == False
            ).count()
        
        return {
            'total': total,
            'available': available,
            'unavailable': unavailable,
            'cooldown': cooldown,
            'enable_proxy': self.config.enable_proxy,
            'rotation_strategy': self.config.proxy_rotation_strategy,
            'last_health_check': self._last_health_check
        }


def get_proxy_manager() -> ProxyManager:
    """
    获取全局代理管理器实例
    
    Returns:
        ProxyManager: 代理管理器
    """
    return ProxyManager()
