"""
多源网络爬虫聚合采集框架 - 数据处理模块

功能：
1. 数据清洗（HTML 清理、格式标准化）
2. 数据去重（URL 去重、内容去重）
3. 数据持久化（批量写入数据库）
4. 数据导出（JSON、CSV 等格式）

作者：爬虫框架开发团队
版本：1.0.0
"""

import hashlib
import json
import os
import re
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Optional, Dict, Any, List, Set
from urllib.parse import urlparse

from config.settings import settings
from database.models import CrawlRecord, DeduplicationRecord, Site
from database.session import get_session
from utils.helpers import clean_html, calculate_md5
from utils.logger import get_logger


logger = get_logger('data_processor')


class DataCleaner:
    """
    数据清洗器
    
    负责清洗原始爬取数据，包括 HTML 清理、格式标准化等
    """
    
    def __init__(self):
        self.config = settings.data
    
    def clean(self, record: CrawlRecord) -> CrawlRecord:
        """
        清洗数据
        
        Args:
            record: 原始爬取记录
            
        Returns:
            CrawlRecord: 清洗后的记录
        """
        if not self.config.enable_cleaning:
            return record
        
        # 清理 HTML 内容
        if record.content:
            cleaned = self._clean_content(record.content)
            record.cleaned_content = cleaned
        
        # 清理标题
        if record.title:
            record.title = self._clean_text(record.title)
        
        # 标准化 URL
        if record.url:
            record.url = self._normalize_url(record.url)
        
        # 设置 URL 指纹
        if not record.url_fingerprint:
            record.set_url_fingerprint()
        
        # 设置内容指纹
        if not record.content_fingerprint:
            record.set_content_fingerprint()
        
        record.is_cleaned = True
        
        return record
    
    def _clean_content(self, content: str) -> str:
        """
        清洗内容
        
        Args:
            content: 原始内容
            
        Returns:
            str: 清洗后的内容
        """
        if not content:
            return ''
        
        # 移除 HTML 标签
        if self.config.remove_html_tags:
            content = clean_html(content, remove_tags=True, trim_whitespace=False)
        
        # 修剪空白字符
        if self.config.trim_whitespace:
            # 替换多个空白字符为单个空格
            content = re.sub(r'\s+', ' ', content)
            content = content.strip()
        
        return content
    
    def _clean_text(self, text: str) -> str:
        """
        清理文本
        
        Args:
            text: 原始文本
            
        Returns:
            str: 清理后的文本
        """
        if not text:
            return ''
        
        # 替换 HTML 实体
        text = re.sub(r'&nbsp;', ' ', text)
        text = re.sub(r'&amp;', '&', text)
        text = re.sub(r'&lt;', '<', text)
        text = re.sub(r'&gt;', '>', text)
        text = re.sub(r'&quot;', '"', text)
        
        # 修剪空白
        text = text.strip()
        
        return text
    
    def _normalize_url(self, url: str) -> str:
        """
        标准化 URL
        
        Args:
            url: 原始 URL
            
        Returns:
            str: 标准化后的 URL
        """
        if not url:
            return ''
        
        try:
            parsed = urlparse(url)
            
            # 移除默认端口
            netloc = parsed.netloc
            if parsed.port in (80, 443) and ':' in netloc:
                netloc = netloc.split(':')[0]
            
            # 标准化路径
            path = parsed.path or '/'
            if not path.startswith('/'):
                path = '/' + path
            
            # 移除片段标识符
            normalized = f"{parsed.scheme}://{netloc}{path}"
            if parsed.query:
                normalized += f"?{parsed.query}"
            
            return normalized
        except Exception:
            return url
    
    def clean_batch(self, records: List[CrawlRecord]) -> List[CrawlRecord]:
        """
        批量清洗数据
        
        Args:
            records: 原始记录列表
            
        Returns:
            List[CrawlRecord]: 清洗后的记录列表
        """
        cleaned_records = []
        for record in records:
            try:
                cleaned = self.clean(record)
                cleaned_records.append(cleaned)
            except Exception as e:
                logger.error(f"数据清洗失败: {e}")
                cleaned_records.append(record)
        
        return cleaned_records


class Deduplicator:
    """
    去重器
    
    负责检查数据是否重复，支持 URL 去重和内容去重
    """
    
    def __init__(self):
        self.config = settings.data
        self._memory_cache: Set[str] = set()  # 内存缓存
        
        # 根据配置选择去重存储方式
        self._storage_type = self.config.deduplication_storage
    
    def is_duplicate(self, record: CrawlRecord) -> bool:
        """
        检查记录是否重复
        
        Args:
            record: 爬取记录
            
        Returns:
            bool: 是否重复
        """
        if not self.config.enable_deduplication:
            return False
        
        # 首先检查内存缓存（快速）
        if self._check_memory_cache(record):
            record.is_duplicate = True
            return True
        
        # 然后检查数据库
        if self._check_database(record):
            record.is_duplicate = True
            return True
        
        # 添加到缓存
        self._add_to_cache(record)
        
        return False
    
    def _check_memory_cache(self, record: CrawlRecord) -> bool:
        """
        检查内存缓存
        
        Args:
            record: 爬取记录
            
        Returns:
            bool: 是否在缓存中
        """
        if record.url_fingerprint:
            if record.url_fingerprint in self._memory_cache:
                return True
        
        if record.content_fingerprint:
            if record.content_fingerprint in self._memory_cache:
                return True
        
        return False
    
    def _check_database(self, record: CrawlRecord) -> bool:
        """
        检查数据库中的去重记录
        
        Args:
            record: 爬取记录
            
        Returns:
            bool: 是否存在重复
        """
        with get_session() as session:
            # 检查 URL 指纹
            if record.url_fingerprint:
                existing = session.query(DeduplicationRecord).filter(
                    DeduplicationRecord.url_fingerprint == record.url_fingerprint
                ).first()
                
                if existing:
                    logger.debug(f"URL 去重命中: {record.url}")
                    record.duplicate_of = existing.original_record_id
                    return True
            
            # 检查内容指纹
            if record.content_fingerprint:
                existing = session.query(DeduplicationRecord).filter(
                    DeduplicationRecord.content_fingerprint == record.content_fingerprint
                ).first()
                
                if existing:
                    logger.debug(f"内容去重命中: {record.url}")
                    record.duplicate_of = existing.original_record_id
                    return True
        
        return False
    
    def _add_to_cache(self, record: CrawlRecord):
        """
        添加到缓存
        
        Args:
            record: 爬取记录
        """
        # 内存缓存
        if record.url_fingerprint:
            self._memory_cache.add(record.url_fingerprint)
        
        if record.content_fingerprint:
            self._memory_cache.add(record.content_fingerprint)
        
        # 数据库缓存
        with get_session() as session:
            dedup_record = DeduplicationRecord(
                site_id=record.site_id,
                url_fingerprint=record.url_fingerprint,
                content_fingerprint=record.content_fingerprint,
                original_record_id=record.id
            )
            session.add(dedup_record)
            session.commit()
    
    def clear_memory_cache(self):
        """
        清除内存缓存
        """
        self._memory_cache.clear()
        logger.info("内存去重缓存已清除")
    
    def deduplicate_batch(self, records: List[CrawlRecord]) -> List[CrawlRecord]:
        """
        批量去重
        
        Args:
            records: 记录列表
            
        Returns:
            List[CrawlRecord]: 去重后的记录列表（仅保留非重复项）
        """
        unique_records = []
        duplicate_count = 0
        
        for record in records:
            if self.is_duplicate(record):
                duplicate_count += 1
            else:
                unique_records.append(record)
        
        logger.info(f"批量去重完成: 总数 {len(records)}, 重复 {duplicate_count}, 保留 {len(unique_records)}")
        
        return unique_records


class DataPersister:
    """
    数据持久化器
    
    负责将数据写入数据库，支持批量插入
    """
    
    def __init__(self):
        self.config = settings.data
        self._batch_buffer: List[CrawlRecord] = []
    
    def save(self, record: CrawlRecord) -> bool:
        """
        保存单条记录
        
        Args:
            record: 爬取记录
            
        Returns:
            bool: 是否保存成功
        """
        try:
            with get_session() as session:
                # 检查是否已存在
                if record.url_fingerprint:
                    existing = session.query(CrawlRecord).filter(
                        CrawlRecord.url_fingerprint == record.url_fingerprint
                    ).first()
                    
                    if existing:
                        # 更新现有记录
                        existing.update_from_dict(record.to_dict())
                        existing.updated_at = datetime.utcnow()
                        session.commit()
                        logger.debug(f"更新记录: {record.url}")
                        return True
                
                # 插入新记录
                session.add(record)
                session.commit()
                logger.debug(f"保存新记录: {record.url}")
                return True
                
        except Exception as e:
            logger.error(f"保存记录失败: {e}")
            return False
    
    def add_to_batch(self, record: CrawlRecord):
        """
        添加到批量缓冲区
        
        Args:
            record: 爬取记录
        """
        self._batch_buffer.append(record)
        
        # 如果达到批量大小，自动提交
        if len(self._batch_buffer) >= self.config.batch_insert_size:
            self.flush_batch()
    
    def flush_batch(self) -> int:
        """
        刷新批量缓冲区
        
        Returns:
            int: 成功保存的记录数
        """
        if not self._batch_buffer:
            return 0
        
        success_count = 0
        
        try:
            with get_session() as session:
                for record in self._batch_buffer:
                    try:
                        session.add(record)
                        success_count += 1
                    except Exception as e:
                        logger.error(f"批量保存记录失败: {e}")
                
                session.commit()
                logger.info(f"批量保存完成: 成功 {success_count}/{len(self._batch_buffer)}")
                
        except Exception as e:
            logger.error(f"批量提交失败: {e}")
        
        finally:
            self._batch_buffer.clear()
        
        return success_count
    
    def save_batch(self, records: List[CrawlRecord]) -> int:
        """
        批量保存记录
        
        Args:
            records: 记录列表
            
        Returns:
            int: 成功保存的记录数
        """
        success_count = 0
        
        # 分批处理
        batch_size = self.config.batch_insert_size
        
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            
            try:
                with get_session() as session:
                    session.add_all(batch)
                    session.commit()
                    success_count += len(batch)
                    logger.debug(f"批量保存批次 {i // batch_size + 1}: {len(batch)} 条记录")
            except Exception as e:
                logger.error(f"批量保存批次失败: {e}")
                # 尝试逐条保存
                for record in batch:
                    if self.save(record):
                        success_count += 1
        
        logger.info(f"批量保存完成: 成功 {success_count}/{len(records)}")
        return success_count


class DataExporter:
    """
    数据导出器
    
    负责将数据导出为各种格式（JSON、CSV 等）
    """
    
    def __init__(self):
        self.config = settings.data
    
    def export_to_json(self, records: List[CrawlRecord],
                        output_path: str, indent: int = 2) -> int:
        """
        导出为 JSON 格式
        
        Args:
            records: 记录列表
            output_path: 输出文件路径
            indent: 缩进空格数
            
        Returns:
            int: 导出的记录数
        """
        try:
            # 确保目录存在
            output_dir = os.path.dirname(output_path)
            if output_dir and not os.path.exists(output_dir):
                os.makedirs(output_dir, exist_ok=True)
            
            # 转换为字典列表
            data = []
            for record in records:
                item = {
                    'id': record.id,
                    'url': record.url,
                    'title': record.title,
                    'content': record.cleaned_content or record.content,
                    'publish_time': str(record.publish_time) if record.publish_time else None,
                    'site_id': record.site_id,
                    'task_id': record.task_id,
                    'crawl_depth': record.crawl_depth,
                    'created_at': str(record.created_at),
                }
                if record.meta_data:
                    item['meta_data'] = record.meta_data
                data.append(item)
            
            # 写入文件
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=indent, default=str)
            
            logger.info(f"导出 JSON 完成: {output_path}, 共 {len(records)} 条记录")
            return len(records)
            
        except Exception as e:
            logger.error(f"导出 JSON 失败: {e}")
            return 0
    
    def export_to_csv(self, records: List[CrawlRecord],
                       output_path: str, delimiter: str = ',') -> int:
        """
        导出为 CSV 格式
        
        Args:
            records: 记录列表
            output_path: 输出文件路径
            delimiter: 分隔符
            
        Returns:
            int: 导出的记录数
        """
        import csv
        
        try:
            # 确保目录存在
            output_dir = os.path.dirname(output_path)
            if output_dir and not os.path.exists(output_dir):
                os.makedirs(output_dir, exist_ok=True)
            
            # 定义字段
            fieldnames = [
                'id', 'url', 'title', 'content', 'publish_time',
                'site_id', 'task_id', 'crawl_depth', 'created_at'
            ]
            
            with open(output_path, 'w', encoding='utf-8-sig', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=delimiter)
                writer.writeheader()
                
                for record in records:
                    row = {
                        'id': record.id,
                        'url': record.url,
                        'title': record.title or '',
                        'content': (record.cleaned_content or record.content or '')[:10000],
                        'publish_time': str(record.publish_time) if record.publish_time else '',
                        'site_id': record.site_id,
                        'task_id': record.task_id or '',
                        'crawl_depth': record.crawl_depth,
                        'created_at': str(record.created_at),
                    }
                    writer.writerow(row)
            
            logger.info(f"导出 CSV 完成: {output_path}, 共 {len(records)} 条记录")
            return len(records)
            
        except Exception as e:
            logger.error(f"导出 CSV 失败: {e}")
            return 0


class DataProcessor:
    """
    数据处理器
    
    整合清洗、去重、持久化功能的统一入口
    """
    
    def __init__(self):
        self.cleaner = DataCleaner()
        self.deduplicator = Deduplicator()
        self.persister = DataPersister()
        self.exporter = DataExporter()
    
    def process(self, record: CrawlRecord) -> CrawlRecord:
        """
        处理单条记录
        
        执行清洗、去重、持久化
        
        Args:
            record: 原始记录
            
        Returns:
            CrawlRecord: 处理后的记录
        """
        # 1. 清洗数据
        record = self.cleaner.clean(record)
        
        # 2. 检查去重
        if self.deduplicator.is_duplicate(record):
            logger.debug(f"记录被标记为重复: {record.url}")
            return record
        
        # 3. 持久化
        self.persister.save(record)
        record.is_stored = True
        
        return record
    
    def process_batch(self, records: List[CrawlRecord]) -> List[CrawlRecord]:
        """
        批量处理记录
        
        Args:
            records: 原始记录列表
            
        Returns:
            List[CrawlRecord]: 处理后的记录列表
        """
        # 1. 批量清洗
        records = self.cleaner.clean_batch(records)
        
        # 2. 批量去重
        records = self.deduplicator.deduplicate_batch(records)
        
        # 3. 批量持久化
        if records:
            self.persister.save_batch(records)
            for record in records:
                record.is_stored = True
        
        return records
    
    def flush(self):
        """
        刷新批量缓冲区
        """
        self.persister.flush_batch()
    
    def clear_cache(self):
        """
        清除缓存
        """
        self.deduplicator.clear_memory_cache()
