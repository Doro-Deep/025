"""
多源网络爬虫聚合采集框架 - 代理池管理模块

【修复说明 v1.0.1】
1. 修复了 asyncio.run 在已有事件循环中报错的问题
2. 添加了异步/同步锁保护，防止并发数据错乱
3. 支持配置热更新，不需要重启框架

功能：
1. 代理获取（API/文件/手动）
2. 代理健康检查
3. 代理轮换策略
4. 代理使用统计
5. 失败代理冷却机制
6. 配置热更新

作者：爬虫框架开发团队
版本：1.0.1
"""

import asyncio
import hashlib
import random
import threading
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any, Callable
from urllib.parse import urlparse

import aiohttp
from sqlalchemy.orm import Session

from config.settings import settings, Settings
from database.models import ProxyIP, ProxyStatus
from database.session import get_session
from utils.logger import get_logger


logger = get_logger('proxy_manager')


class ConfigWatcher:
    """
    配置监视器
    
    用于检测配置变化并触发回调
    """
    
    def __init__(self):
        self._config_hash: Optional[str] = None
        self._callbacks: List[Callable] = []
    
    def _calculate_hash(self, config) -> str:
        """
        计算配置的哈希值
        
        Args:
            config: 配置对象
            
        Returns:
            str: 哈希值
        """
        config_dict = {
            'enable_proxy': config.enable_proxy,
            'proxy_type': config.proxy_type,
            'proxy_source': config.proxy_source,
            'proxy_api_url': config.proxy_api_url,
            'proxy_file_path': config.proxy_file_path,
            'proxy_check_url': config.proxy_check_url,
            'proxy_check_timeout': config.proxy_check_timeout,
            'proxy_rotation_strategy': config.proxy_rotation_strategy,
            'proxy_health_check_interval': config.proxy_health_check_interval,
            'max_proxy_usage': config.max_proxy_usage,
            'proxy_cooldown_time': config.proxy_cooldown_time,
        }
        
        config_str = str(sorted(config_dict.items()))
        return hashlib.md5(config_str.encode('utf-8')).hexdigest()
    
    def check_changed(self, config) -> bool:
        """
        检查配置是否变化
        
        Args:
            config: 当前配置
            
        Returns:
            bool: 是否变化
        """
        current_hash = self._calculate_hash(config)
        
        if self._config_hash is None:
            self._config_hash = current_hash
            return False
        
        if current_hash != self._config_hash:
            self._config_hash = current_hash
            return True
        
        return False
    
    def add_callback(self, callback: Callable):
        """
        添加配置变化回调
        
        Args:
            callback: 回调函数
        """
        self._callbacks.append(callback)
    
    def notify_callbacks(self):
        """
        通知所有回调函数
        """
        for callback in self._callbacks:
            try:
                callback()
            except Exception as e:
                logger.error(f"配置回调执行失败: {e}")


class ProxyManager:
    """
    代理管理器
    
    负责代理池的管理、获取、健康检查和轮换
    
    【线程/协程安全】
    - 所有访问共享状态的方法都有锁保护
    - 支持同步和异步两种调用方式
    - 自动检测当前运行环境
    
    【配置热更新】
    - 每次访问配置时重新读取
    - 检测配置变化并自动触发更新
    - 支持手动重新加载
    """
    
    _instance = None
    _instance_lock = threading.Lock()
    
    def __new__(cls):
        """
        线程安全的单例模式
        """
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance
    
    def __init__(self):
        if self._initialized:
            return
        
        # 配置相关
        self._config_watcher = ConfigWatcher()
        
        # 共享状态（需要锁保护）
        self._proxies: List[ProxyIP] = []
        self._last_health_check: Optional[datetime] = None
        self._current_index = 0
        
        # 锁
        self._async_lock: Optional[asyncio.Lock] = None
        self._sync_lock = threading.Lock()
        
        # 初始化状态
        self._initialized = True
        
        # 检查初始配置
        config = self._get_config()
        self._config_watcher.check_changed(config)
        
        # 如果启用代理，尝试同步初始化（但不使用 asyncio.run）
        if config.enable_proxy:
            self._initialize_sync_safe()
    
    def _get_config(self):
        """
        获取当前配置（每次都重新读取，支持热更新）
        
        Returns:
            ProxyConfig: 当前代理配置
        """
        # 每次都重新读取，支持热更新
        return settings.proxy
    
    def _get_async_lock(self) -> asyncio.Lock:
        """
        获取异步锁（懒加载）
        
        Returns:
            asyncio.Lock: 异步锁
        """
        if self._async_lock is None:
            self._async_lock = asyncio.Lock()
        return self._async_lock
    
    def _run_async_safe(self, coro):
        """
        安全地运行异步代码（检测是否已有事件循环）
        
        Args:
            coro: 协程
            
        Returns:
            协程执行结果
        """
        try:
            # 尝试获取当前事件循环
            loop = asyncio.get_running_loop()
            
            # 如果已有事件循环运行
            if loop.is_running():
                # 创建一个新线程来运行这个任务
                import concurrent.futures
                
                def run_in_thread():
                    new_loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(new_loop)
                    try:
                        return new_loop.run_until_complete(coro)
                    finally:
                        new_loop.close()
                
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(run_in_thread)
                    return future.result()
            else:
                # 循环存在但未运行，直接使用
                return loop.run_until_complete(coro)
                
        except RuntimeError:
            # 没有当前事件循环，创建一个新的
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                return loop.run_until_complete(coro)
            finally:
                loop.close()
    
    def _initialize_sync_safe(self):
        """
        安全的同步初始化
        
        不调用 asyncio.run，避免在已有事件循环中报错
        """
        logger.info("初始化代理池（安全模式）...")
        
        with self._sync_lock:
            # 先从数据库加载代理
            with get_session() as session:
                self._proxies = session.query(ProxyIP).filter(
                    ProxyIP.status == ProxyStatus.AVAILABLE.value,
                    ProxyIP.is_deleted == False
                ).all()
            
            logger.info(f"已加载 {len(self._proxies)} 个可用代理")
            
            # 如果没有可用代理，记录警告但不尝试异步获取
            # 异步获取将在首次需要时进行
            if not self._proxies:
                logger.warning(
                    "没有可用代理，将在首次请求时尝试从配置的来源获取"
                )
    
    def check_config_changed(self) -> bool:
        """
        检查配置是否变化
        
        Returns:
            bool: 是否变化
        """
        config = self._get_config()
        return self._config_watcher.check_changed(config)
    
    async def reload_config_async(self):
        """
        异步重新加载配置
        
        当配置变化时调用此方法
        """
        logger.info("检测到配置变化，重新加载代理配置...")
        
        async with self._get_async_lock():
            config = self._get_config()
            
            # 如果启用了代理
            if config.enable_proxy:
                # 从数据库重新加载代理
                with get_session() as session:
                    self._proxies = session.query(ProxyIP).filter(
                        ProxyIP.status == ProxyStatus.AVAILABLE.value,
                        ProxyIP.is_deleted == False
                    ).all()
                
                logger.info(f"已重新加载 {len(self._proxies)} 个可用代理")
                
                # 如果没有可用代理，尝试从配置的来源获取
                if not self._proxies:
                    await self._fetch_proxies()
            else:
                # 禁用代理，清空列表
                self._proxies = []
                logger.info("代理已禁用，清空代理池")
    
    def reload_config(self):
        """
        同步重新加载配置
        """
        self._run_async_safe(self.reload_config_async())
    
    # ==================== 代理获取 ====================
    
    async def _fetch_proxies(self):
        """
        从配置的来源获取代理
        """
        config = self._get_config()
        
        if config.proxy_source == 'api' and config.proxy_api_url:
            await self._fetch_from_api()
        elif config.proxy_source == 'file' and config.proxy_file_path:
            await self._fetch_from_file()
    
    async def _fetch_from_api(self):
        """
        从 API 获取代理
        """
        config = self._get_config()
        
        if not config.proxy_api_url:
            logger.warning("代理 API URL 未配置")
            return
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    config.proxy_api_url,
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
        config = self._get_config()
        
        if not config.proxy_file_path:
            logger.warning("代理文件路径未配置")
            return
        
        try:
            proxies = []
            with open(config.proxy_file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    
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
        """
        config = self._get_config()
        
        try:
            if '://' not in line:
                line = f"{config.proxy_type}://{line}"
            
            parsed = urlparse(line)
            
            proxy = {
                'ip': parsed.hostname,
                'port': parsed.port or 8080,
                'proxy_type': parsed.scheme or config.proxy_type,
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
        """
        proxies = []
        
        if isinstance(data, list):
            for item in data:
                proxy = self._parse_api_item(item)
                if proxy:
                    proxies.append(proxy)
        elif isinstance(data, dict):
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
        """
        config = self._get_config()
        
        if isinstance(item, str):
            return self._parse_proxy_line(item)
        
        if isinstance(item, dict):
            ip = item.get('ip') or item.get('host')
            port = item.get('port')
            proxy_type = item.get('type') or item.get('proxy_type') or config.proxy_type
            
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
    
    # ==================== 健康检查 ====================
    
    async def _health_check_async(self):
        """
        异步健康检查（带锁保护）
        """
        logger.info("开始代理健康检查...")
        
        async with self._get_async_lock():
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
    
    def _health_check_sync(self):
        """
        同步健康检查
        """
        self._run_async_safe(self._health_check_async())
    
    async def _check_proxy_health(self, proxy: ProxyIP) -> bool:
        """
        检查单个代理的健康状态
        """
        config = self._get_config()
        
        try:
            timeout = aiohttp.ClientTimeout(total=config.proxy_check_timeout)
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                proxy_url = proxy.get_proxy_url()
                
                start_time = asyncio.get_event_loop().time()
                
                async with session.get(
                    config.proxy_check_url,
                    proxy=proxy_url,
                    timeout=timeout
                ) as response:
                    response_time = asyncio.get_event_loop().time() - start_time
                    
                    if response.status == 200:
                        proxy.last_response_time = response_time
                        proxy.last_checked_at = datetime.utcnow()
                        
                        if proxy.avg_response_time is None:
                            proxy.avg_response_time = response_time
                        else:
                            proxy.avg_response_time = (proxy.avg_response_time * 0.7 + response_time * 0.3)
                        
                        return True
                    
                    return False
        except Exception as e:
            logger.debug(f"代理 {proxy.ip}:{proxy.port} 检查失败: {e}")
            return False
    
    # ==================== 添加代理 ====================
    
    async def _add_proxies(self, proxies: List[Dict[str, Any]]):
        """
        添加代理到数据库和内存（带锁保护）
        """
        config = self._get_config()
        
        async with self._get_async_lock():
            with get_session() as session:
                for proxy_data in proxies:
                    existing = session.query(ProxyIP).filter(
                        ProxyIP.ip == proxy_data['ip'],
                        ProxyIP.port == proxy_data['port']
                    ).first()
                    
                    if existing:
                        existing.status = ProxyStatus.TESTING.value
                        existing.proxy_type = proxy_data.get('proxy_type', config.proxy_type)
                        if 'username' in proxy_data:
                            existing.username = proxy_data['username']
                        if 'password' in proxy_data:
                            existing.password = proxy_data['password']
                    else:
                        proxy = ProxyIP(
                            ip=proxy_data['ip'],
                            port=proxy_data['port'],
                            proxy_type=proxy_data.get('proxy_type', config.proxy_type),
                            username=proxy_data.get('username'),
                            password=proxy_data.get('password'),
                            status=ProxyStatus.TESTING.value,
                            source=config.proxy_source
                        )
                        session.add(proxy)
                
                session.commit()
            
            # 健康检查（需要再次获取会话）
            await self._health_check_async()
    
    # ==================== 代理选择 ====================
    
    def _should_health_check(self) -> bool:
        """
        检查是否需要进行健康检查
        
        Returns:
            bool: 是否需要健康检查
        """
        config = self._get_config()
        
        if self._last_health_check is None:
            return True
        
        interval = timedelta(seconds=config.proxy_health_check_interval)
        return datetime.utcnow() - self._last_health_check > interval
    
    async def get_proxy_async(self) -> Optional[ProxyIP]:
        """
        异步获取一个可用代理（带锁保护）
        
        Returns:
            Optional[ProxyIP]: 代理对象，如果没有可用代理返回 None
        """
        config = self._get_config()
        
        # 检查配置变化
        if self.check_config_changed():
            await self.reload_config_async()
        
        if not config.enable_proxy:
            return None
        
        # 检查是否需要健康检查
        if self._should_health_check():
            await self._health_check_async()
        
        async with self._get_async_lock():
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
            strategy = config.proxy_rotation_strategy
            
            if strategy == 'round_robin':
                proxy = self._round_robin_select(available_proxies)
            elif strategy == 'weighted':
                proxy = self._weighted_select(available_proxies)
            else:  # random
                proxy = random.choice(available_proxies)
            
            # 检查使用次数限制（需要同步锁，因为涉及数据库操作）
            if config.max_proxy_usage > 0:
                with get_session() as session:
                    db_proxy = session.query(ProxyIP).get(proxy.id)
                    if db_proxy and db_proxy.total_usage >= config.max_proxy_usage:
                        db_proxy.status = ProxyStatus.UNAVAILABLE.value
                        session.commit()
                        # 递归获取下一个（注意：这里可能需要处理锁的问题）
                        # 简单处理：返回 None 让调用方重试
                        return None
            
            return proxy
    
    def get_proxy(self) -> Optional[ProxyIP]:
        """
        同步获取一个可用代理
        
        Returns:
            Optional[ProxyIP]: 代理对象，如果没有可用代理返回 None
        """
        return self._run_async_safe(self.get_proxy_async())
    
    def _round_robin_select(self, proxies: List[ProxyIP]) -> ProxyIP:
        """
        轮询选择代理（假定调用方已加锁）
        """
        if self._current_index >= len(proxies):
            self._current_index = 0
        
        proxy = proxies[self._current_index]
        self._current_index += 1
        
        return proxy
    
    def _weighted_select(self, proxies: List[ProxyIP]) -> ProxyIP:
        """
        按权重选择代理（假定调用方已加锁）
        """
        # 计算每个代理的权重
        weights = []
        for proxy in proxies:
            success_rate = proxy.get_success_rate()
            response_factor = 1.0
            if proxy.avg_response_time and proxy.avg_response_time > 0:
                response_factor = 1.0 / (proxy.avg_response_time + 0.1)
            
            weight = (success_rate + 1) * response_factor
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
    
    # ==================== 代理统计记录 ====================
    
    def record_proxy_success(self, proxy: ProxyIP, response_time: Optional[float] = None):
        """
        记录代理使用成功
        
        Args:
            proxy: 代理对象
            response_time: 响应时间
        """
        with self._sync_lock:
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
        config = self._get_config()
        
        with self._sync_lock:
            with get_session() as session:
                db_proxy = session.query(ProxyIP).get(proxy.id)
                if db_proxy:
                    db_proxy.record_failure(reason)
                    
                    # 设置冷却时间
                    db_proxy.cooldown_until = datetime.utcnow() + timedelta(
                        seconds=config.proxy_cooldown_time
                    )
                    
                    session.commit()
            
            # 从内存列表中移除（下次健康检查时可能会恢复）
            self._proxies = [p for p in self._proxies if p.id != proxy.id]
    
    # ==================== 手动添加代理 ====================
    
    async def add_proxy_manually_async(self, ip: str, port: int, proxy_type: str = 'http',
                                         username: Optional[str] = None, 
                                         password: Optional[str] = None) -> bool:
        """
        异步手动添加代理
        
        Args:
            ip: 代理 IP
            port: 代理端口
            proxy_type: 代理类型
            username: 用户名（可选）
            password: 密码（可选）
            
        Returns:
            bool: 是否添加成功
        """
        async with self._get_async_lock():
            with get_session() as session:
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
                
                # 添加到内存列表
                self._proxies.append(proxy)
                
                return True
    
    def add_proxy_manually(self, ip: str, port: int, proxy_type: str = 'http',
                            username: Optional[str] = None, 
                            password: Optional[str] = None) -> bool:
        """
        同步手动添加代理
        """
        return self._run_async_safe(
            self.add_proxy_manually_async(ip, port, proxy_type, username, password)
        )
    
    # ==================== 统计信息 ====================
    
    def get_proxy_stats(self) -> Dict[str, Any]:
        """
        获取代理池统计信息
        
        Returns:
            Dict: 统计信息
        """
        config = self._get_config()
        
        with self._sync_lock:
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
                'enable_proxy': config.enable_proxy,
                'rotation_strategy': config.proxy_rotation_strategy,
                'last_health_check': self._last_health_check,
                'config_watcher_initialized': self._config_watcher._config_hash is not None,
            }


def get_proxy_manager() -> ProxyManager:
    """
    获取全局代理管理器实例
    
    Returns:
        ProxyManager: 代理管理器
    """
    return ProxyManager()
