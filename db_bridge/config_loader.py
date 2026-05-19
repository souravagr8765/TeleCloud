import json
import yaml
import os

class ConfigLoader:
    def __init__(self, config_path):
        self.config_path = config_path
        self.config = self._load_config()

    def _load_config(self):
        if not os.path.exists(self.config_path):
            raise FileNotFoundError(f"Configuration file not found: {self.config_path}")
        
        _, ext = os.path.splitext(self.config_path)
        with open(self.config_path, 'r') as f:
            if ext.lower() in ['.yaml', '.yml']:
                return yaml.safe_load(f)
            elif ext.lower() == '.json':
                return json.load(f)
            else:
                raise ValueError(f"Unsupported configuration format: {ext}")

    def get_local_db_path(self):
        return self.config.get('local_db', {}).get('path', 'local_cache.db')

    def get_active_providers(self):
        providers = self.config.get('providers', {})
        return {name: info for name, info in providers.items() if info.get('active', False)}

    def get_smtp_config(self):
        return self.config.get('smtp', {})

    def get_excluded_tables(self):
        return self.config.get('sync', {}).get('exclude_tables', [])
