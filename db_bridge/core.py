from logger import logger
import time
import os
from sqlalchemy import create_engine, text, MetaData, Table, insert, update
from .config_loader import ConfigLoader
from .alerting import Alerter
from .sync import SyncManager
import logging

log = logger.getLogger("db_bridge")

class DatabaseBridge:
    def __init__(self, config_path):
        self.config_loader = ConfigLoader(config_path)
        self.alerter = Alerter(self.config_loader.get_smtp_config())
        self.engines = {}
        self.active_online_providers = []
        self.metadata = MetaData()
        
        # Check if local DB exists BEFORE initializing connections (which might create it)
        local_path = self.config_loader.get_local_db_path()
        self.local_db_existed = os.path.exists(local_path)
        
        self._initialize_connections()
        self._sync_databases()

    def _initialize_connections(self):
        # 1. Initialize Local SQLite
        local_path = self.config_loader.get_local_db_path()
        try:
            self.engines['local'] = create_engine(f"sqlite:///{local_path}")
            # Test connection
            with self.engines['local'].connect() as conn:
                conn.execute(text("SELECT 1"))
        except Exception as e:
            raise RuntimeError(f"Failed to initialize local database: {e}")

        # 2. Initialize Online Providers
        online_providers = self.config_loader.get_active_providers()
        for name, info in online_providers.items():
            try:
                engine = create_engine(info['url'])
                with engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                self.engines[name] = engine
                self.active_online_providers.append(name)
            except Exception as e:
                self.alerter.send_alert(name, str(e))
                log.warning(f"Provider '{name}' unreachable. Skipping.")

    def _sync_databases(self):
        log.info("Starting database synchronization (Timestamp-based)...")
        sync_manager = SyncManager(self)
        sync_manager.sync_all_tables()
        log.info("Synchronization complete.")

    def get_engine(self, name='local'):
        return self.engines.get(name)

    def insert_row(self, table_name, data_dict):
        """Insert a row with automatic updated_at timestamp across all nodes."""
        data_dict['updated_at'] = time.time()
        results = {}
        for name, engine in self.engines.items():
            if name != 'local' and name not in self.active_online_providers:
                continue
            try:
                # Use engine-specific metadata to avoid collisions
                metadata = MetaData()
                table = Table(table_name, metadata, autoload_with=engine)
                with engine.begin() as conn:
                    results[name] = conn.execute(insert(table).values(**data_dict))
            except Exception as e:
                log.error(f"Error inserting into {name}: {e}")
        return results

    def update_row(self, table_name, data_dict, conditions):
        """Update rows with automatic updated_at timestamp across all nodes."""
        data_dict['updated_at'] = time.time()
        results = {}
        for name, engine in self.engines.items():
            if name != 'local' and name not in self.active_online_providers:
                continue
            try:
                metadata = MetaData()
                table = Table(table_name, metadata, autoload_with=engine)
                stmt = update(table)
                for col, val in conditions.items():
                    stmt = stmt.where(getattr(table.c, col) == val)
                with engine.begin() as conn:
                    results[name] = conn.execute(stmt.values(**data_dict))
            except Exception as e:
                log.error(f"Error updating {name}: {e}")
        return results

    def execute_on_all(self, query, params=None):
        """Execute a raw SQL write operation on all active databases."""
        results = {}
        try:
            with self.engines['local'].begin() as conn:
                results['local'] = conn.execute(text(query), params or {})
        except Exception as e:
            raise RuntimeError(f"Local write failed: {e}")

        for name in self.active_online_providers:
            try:
                with self.engines[name].begin() as conn:
                    results[name] = conn.execute(text(query), params or {})
            except Exception as e:
                log.error(f"Error writing to {name}: {e}")
        
        return results

    def execute_local(self, query, params=None):
        """Execute a raw SQL write operation only on the local database."""
        try:
            with self.engines['local'].begin() as conn:
                return conn.execute(text(query), params or {})
        except Exception as e:
            raise RuntimeError(f"Local write failed: {e}")

    def query_local(self, query, params=None):
        """Standard read operation from local cache."""
        with self.engines['local'].connect() as conn:
            return conn.execute(text(query), params or {}).fetchall()
