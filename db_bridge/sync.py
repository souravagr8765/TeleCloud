import time
import json
import os
from sqlalchemy import inspect, text, MetaData, Table, select, insert, update, bindparam
from sqlalchemy.exc import SQLAlchemyError

class SyncManager:
    def __init__(self, bridge):
        self.bridge = bridge
        self.engines = bridge.engines
        self.active_online = bridge.active_online_providers
        self.state_file = "bridge_state.json"

    def sync_all_tables(self):
        """Discover tables and synchronize them using timestamp-based logic."""
        all_tables = self._discover_tables()
        print(f"Discovered tables for sync: {list(all_tables)}")
        
        last_run = self._get_last_run_time()
        
        # FIX: If local database was missing/recreated, force a full sync
        if not self.bridge.local_db_existed:
            print("Local database was missing. Forcing full sync to recover all data.")
            last_run = None
            
        current_run_time = time.time()

        for table_name in all_tables:
            print(f"Processing table: {table_name}")
            try:
                self._sync_table(table_name, last_run)
            except Exception as e:
                print(f"Failed to sync table '{table_name}': {e}")

        self._set_last_run_time(current_run_time)

    def _discover_tables(self):
        """Get a union of all table names across all databases, excluding configured exceptions."""
        tables = set()
        excluded = self.bridge.config_loader.get_excluded_tables()
        for name, engine in self.engines.items():
            try:
                inspector = inspect(engine)
                for table_name in inspector.get_table_names():
                    if table_name not in excluded:
                        tables.add(table_name)
            except Exception as e:
                print(f"Could not inspect engine '{name}': {e}")
        return tables

    def _get_last_run_time(self):
        if not os.path.exists(self.state_file):
            return None
        try:
            with open(self.state_file, 'r') as f:
                data = json.load(f)
                return data.get('last_run')
        except Exception:
            return None

    def _set_last_run_time(self, timestamp):
        try:
            with open(self.state_file, 'w') as f:
                json.dump({'last_run': timestamp}, f)
        except Exception as e:
            print(f"Failed to save sync state: {e}")

    def _ensure_updated_at_column(self, engine, table_name, engine_name):
        inspector = inspect(engine)
        columns = [col['name'] for col in inspector.get_columns(table_name)]
        if 'updated_at' not in columns:
            print(f"Adding 'updated_at' column to '{table_name}' in '{engine_name}'...")
            try:
                with engine.begin() as conn:
                    conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN updated_at REAL DEFAULT 0.0"))
            except Exception as e:
                print(f"Failed to add updated_at to '{table_name}' in '{engine_name}': {e}")

    def _sync_table(self, table_name, last_run):
        all_active_names = ['local'] + self.active_online
        
        # 1. Ensure schemas
        for name in all_active_names:
            engine = self.engines[name]
            inspector = inspect(engine)
            if table_name not in inspector.get_table_names():
                master_engine = None
                for candidate_name in all_active_names:
                    cand_inspector = inspect(self.engines[candidate_name])
                    if table_name in cand_inspector.get_table_names():
                        master_engine = self.engines[candidate_name]
                        break
                
                if master_engine:
                    print(f"Table '{table_name}' missing in '{name}'. Replicating...")
                    metadata = MetaData()
                    master_table = Table(table_name, metadata, autoload_with=master_engine)
                    try:
                        master_table.create(engine)
                    except Exception as e:
                        print(f"Failed to create table '{table_name}' in '{name}': {e}")
                        continue
            
            self._ensure_updated_at_column(engine, table_name, name)

        # 2. Gather modified rows
        all_rows = []
        for name in all_active_names:
            engine = self.engines[name]
            inspector = inspect(engine)
            if table_name not in inspector.get_table_names():
                continue

            metadata = MetaData()
            table = Table(table_name, metadata, autoload_with=engine)
            with engine.connect() as conn:
                if last_run is None:
                    # Full sync: get everything
                    rows = conn.execute(select(table)).fetchall()
                else:
                    # Delta sync: get only rows modified since last run
                    rows = conn.execute(select(table).where(table.c.updated_at > last_run)).fetchall()
                for row in rows:
                    all_rows.append((name, dict(row._mapping)))

        if not all_rows:
            return
            
        # 3. Merge rows
        local_metadata = MetaData()
        ref_table = Table(table_name, local_metadata, autoload_with=self.engines['local'])
        pk_cols = [c.name for c in ref_table.primary_key.columns]
        if not pk_cols:
            print(f"Skipping merge for '{table_name}' - No primary key.")
            return
        pk_col = pk_cols[0]
        merged_data = {}
        for source_db, row_dict in all_rows:
            pk_val = row_dict[pk_col]
            if pk_val not in merged_data:
                merged_data[pk_val] = row_dict
            else:
                existing_ts = merged_data[pk_val].get('updated_at') or 0.0
                new_ts = row_dict.get('updated_at') or 0.0
                if float(new_ts) > float(existing_ts):
                    merged_data[pk_val] = row_dict

        # 4. Upsert (Optimized Batch Operations)
        if merged_data:
            print(f"Syncing {len(merged_data)} rows for '{table_name}' across all nodes.")
            for name in all_active_names:
                engine = self.engines[name]
                target_metadata = MetaData()
                table = Table(table_name, target_metadata, autoload_with=engine)
                
                with engine.begin() as conn:
                    # Fetch all existing PKs and updated_at from target in one query
                    existing_rows = conn.execute(select(getattr(table.c, pk_col), table.c.updated_at)).fetchall()
                    existing_map = {row[0]: (row[1] or 0.0) for row in existing_rows}
                    
                    to_insert = []
                    to_update = []
                    
                    for pk_val, row_dict in merged_data.items():
                        if pk_val not in existing_map:
                            to_insert.append(row_dict)
                        else:
                            # Only update if source is actually newer
                            if float(row_dict.get('updated_at') or 0.0) > float(existing_map[pk_val]):
                                to_update.append(row_dict)
                    
                    if to_insert:
                        # Batch insert is very fast
                        print(f"  [{name}] Bulk inserting {len(to_insert)} rows...")
                        conn.execute(insert(table), to_insert)
                    
                    if to_update:
                        # Batch update is trickier for generic SQLAlchemy Core, so we loop here
                        # but at least we saved the N roundtrips for SELECT checks.
                        print(f"  [{name}] Updating {len(to_update)} rows...")
                        for row in to_update:
                            stmt = update(table).where(getattr(table.c, pk_col) == row[pk_col]).values(**row)
                            conn.execute(stmt)
