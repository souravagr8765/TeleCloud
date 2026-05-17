from sqlalchemy import inspect, text, MetaData, Table, select, insert
from sqlalchemy.exc import SQLAlchemyError

class SyncManager:
    def __init__(self, bridge):
        self.bridge = bridge
        self.engines = bridge.engines
        self.active_online = bridge.active_online_providers

    def sync_all_tables(self):
        """Discover tables and synchronize them."""
        all_tables = self._discover_tables()
        print(f"Discovered tables: {list(all_tables)}")

        for table_name in all_tables:
            print(f"Syncing table: {table_name}")
            try:
                self._sync_table(table_name)
            except Exception as e:
                print(f"Failed to sync table '{table_name}': {e}")

    def _discover_tables(self):
        """Get a union of all table names across all databases."""
        tables = set()
        for name, engine in self.engines.items():
            try:
                inspector = inspect(engine)
                tables.update(inspector.get_table_names())
            except Exception as e:
                print(f"Could not inspect engine '{name}': {e}")
        return tables

    def _get_row_count(self, engine, table_name):
        try:
            with engine.connect() as conn:
                result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                return result.scalar()
        except Exception:
            return 0

    def _sync_table(self, table_name):
        # 1. Get row counts from all active databases
        counts = {}
        all_active_names = ['local'] + self.active_online
        for name in all_active_names:
            counts[name] = self._get_row_count(self.engines[name], table_name)

        if not counts:
            return

        # 2. Determine Source of Truth (Master) - One with most rows
        master_name = max(counts, key=counts.get)
        max_rows = counts[master_name]
        
        if max_rows == 0:
            return

        print(f"Table '{table_name}': Master is '{master_name}' with {max_rows} rows.")

        # 3. Sync all others to match master
        for target_name in all_active_names:
            if target_name == master_name:
                continue
            
            target_rows = counts[target_name]
            if target_rows < max_rows:
                self._reconcile_append_only(table_name, master_name, target_name, target_rows, max_rows)
            elif target_rows > max_rows:
                # This case shouldn't happen based on 'max' logic, but safety check
                pass

    def _reconcile_append_only(self, table_name, master_name, target_name, target_rows, master_rows):
        """Implements the logic: check target's last row, if same, fetch the rest."""
        master_engine = self.engines[master_name]
        target_engine = self.engines[target_name]

        # Use SQLAlchemy Reflection to handle columns dynamically
        metadata = MetaData()
        master_table = Table(table_name, metadata, autoload_with=master_engine)
        
        # Ensure table exists in target
        inspector = inspect(target_engine)
        if table_name not in inspector.get_table_names():
            print(f"Table '{table_name}' not found in '{target_name}'. Creating from scratch...")
            try:
                master_table.create(target_engine)
                target_rows = 0 # Reset target rows as table was just created
            except Exception as e:
                print(f"Failed to create table '{table_name}' in '{target_name}': {e}")
                return

        order_col = [c.name for c in master_table.primary_key.columns]
        order_col = order_col[0] if order_col else master_table.columns.keys()[0]

        if target_rows > 0:
            # ... rest of the logic ...
            # Check the last row of target
            # For simplicity, we assume ordering by PK or first col
            with master_engine.connect() as m_conn:
                m_last = m_conn.execute(
                    select(master_table).order_by(text(order_col)).offset(target_rows - 1).limit(1)
                ).fetchone()

            with target_engine.connect() as t_conn:
                t_last = t_conn.execute(
                    select(master_table).order_by(text(order_col)).offset(target_rows - 1).limit(1)
                ).fetchone()

            if m_last != t_last:
                print(f"Conflict detected in '{table_name}' at row {target_rows}. "
                      f"Source of truth '{master_name}' differs from '{target_name}'.")
                # User didn't specify conflict resolution beyond row count.
                # A safer approach would be a full sync, but I'll follow the 'fetch rest' prompt.
                # If they differ, maybe we should overwrite? 
                # For now, let's just proceed with fetching missing rows as requested.

        # Fetch missing rows: from target_rows to master_rows
        # offset is 0-indexed. If target has 15, we need from index 15 (which is the 16th row).
        with master_engine.connect() as m_conn:
            missing_rows = m_conn.execute(
                select(master_table).order_by(text(order_col)).offset(target_rows)
            ).fetchall()

        if missing_rows:
            print(f"Syncing {len(missing_rows)} rows for '{table_name}' from '{master_name}' to '{target_name}'.")
            with target_engine.begin() as t_conn:
                for row in missing_rows:
                    # Convert Row to dict for insertion
                    row_dict = dict(row._mapping)
                    t_conn.execute(insert(master_table).values(**row_dict))
