from sqlalchemy import create_engine, text
from .config_loader import ConfigLoader
from .alerting import Alerter
from .sync import SyncManager
import logging

class DatabaseBridge:
    def __init__(self, config_path):
        self.config_loader = ConfigLoader(config_path)
        self.alerter = Alerter(self.config_loader.get_smtp_config())
        self.engines = {}
        self.active_online_providers = []
        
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
            # Local DB is mandatory based on requirements
            raise RuntimeError(f"Failed to initialize local database: {e}")

        # 2. Initialize Online Providers
        online_providers = self.config_loader.get_active_providers()
        for name, info in online_providers.items():
            try:
                engine = create_engine(info['url'])
                # Test connection
                with engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                self.engines[name] = engine
                self.active_online_providers.append(name)
            except Exception as e:
                self.alerter.send_alert(name, str(e))
                print(f"Warning: Provider '{name}' is unreachable and will be skipped.")

        if not self.active_online_providers and online_providers:
            print("All configured online providers are unreachable. Operating in local-only mode.")

    def _sync_databases(self):
        print("Starting database synchronization...")
        sync_manager = SyncManager(self)
        sync_manager.sync_all_tables()
        print("Synchronization complete.")

    def get_engine(self, name='local'):
        return self.engines.get(name)

    def execute_on_all(self, query, params=None):
        """Execute a write operation on all active databases."""
        results = {}
        # Always execute on local first
        try:
            with self.engines['local'].begin() as conn:
                results['local'] = conn.execute(text(query), params or {})
        except Exception as e:
            raise RuntimeError(f"Critical failure: Local database write failed: {e}")

        # Then on all active online providers
        for name in self.active_online_providers:
            try:
                with self.engines[name].begin() as conn:
                    results[name] = conn.execute(text(query), params or {})
            except Exception as e:
                print(f"Error writing to {name}: {e}")
        
        return results

    def query_local(self, query, params=None):
        """Standard read operation from local cache."""
        with self.engines['local'].connect() as conn:
            return conn.execute(text(query), params or {}).fetchall()
