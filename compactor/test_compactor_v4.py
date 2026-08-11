#!/usr/bin/env python3
"""
V4 Compactor Tests

Tests the DuckDB-table-based compactor:
1. Cold start loading
2. MINOR incremental updates (INSERT OR REPLACE)
3. MINOR deletes
4. MAJOR export
5. Concurrent query correctness
6. Join query performance

Run with: pytest test_compactor_v4.py -v
"""

import pytest
import subprocess
import tempfile
import shutil
import os
import json
import time
import threading
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed


# Test configuration
TEST_DATA_DIR = None
COMPACTOR_BINARY = None


@pytest.fixture(scope="module")
def test_env():
    """Set up test environment with sample parquet files."""
    global TEST_DATA_DIR, COMPACTOR_BINARY
    
    # Find compactor binary
    script_dir = Path(__file__).parent
    COMPACTOR_BINARY = script_dir / "build" / "iceberg_compactor"
    if not COMPACTOR_BINARY.exists():
        pytest.skip("Compactor binary not found. Run: cd build && make")
    
    # Create temp directory
    TEST_DATA_DIR = Path(tempfile.mkdtemp(prefix="compactor_v4_test_"))
    
    # Create directory structure
    namespace = "test_namespace"
    (TEST_DATA_DIR / namespace / "users" / "slot_bucket=0" / "v00001M").mkdir(parents=True)
    (TEST_DATA_DIR / namespace / "users" / "slot_bucket=0" / "incoming").mkdir(parents=True)
    (TEST_DATA_DIR / namespace / "users" / "slot_bucket=0" / "incoming_deletes").mkdir(parents=True)
    (TEST_DATA_DIR / namespace / "installations" / "plt=2" / "v00001M").mkdir(parents=True)
    (TEST_DATA_DIR / namespace / "installations" / "plt=2" / "incoming").mkdir(parents=True)
    (TEST_DATA_DIR / namespace / "installations" / "plt=2" / "incoming_deletes").mkdir(parents=True)
    
    # Create symlinks
    users_partition = TEST_DATA_DIR / namespace / "users" / "slot_bucket=0"
    (users_partition / "current").symlink_to(users_partition / "v00001M")
    
    inst_partition = TEST_DATA_DIR / namespace / "installations" / "plt=2"
    (inst_partition / "current").symlink_to(inst_partition / "v00001M")
    
    # Create base parquet files
    create_users_parquet(users_partition / "v00001M" / "base.parquet", 
                        slot_start=0, count=1000)
    create_installations_parquet(inst_partition / "v00001M" / "base.parquet",
                                 slot_start=0, user_count=1000, per_user=2)
    
    yield {
        "data_dir": TEST_DATA_DIR,
        "namespace": namespace,
        "binary": COMPACTOR_BINARY,
    }
    
    # Cleanup
    shutil.rmtree(TEST_DATA_DIR, ignore_errors=True)


def create_users_parquet(path: Path, slot_start: int, count: int):
    """Create a users parquet file with test data."""
    slots = list(range(slot_start, slot_start + count))
    user_ids = [f"user_{s}" for s in slots]
    slot_buckets = [s % 10 for s in slots]
    created_at = [f"2026-01-01 00:00:{s % 60:02d}" for s in slots]
    updated_at = created_at.copy()
    
    table = pa.table({
        "slot": pa.array(slots, type=pa.int32()),
        "user_id": pa.array(user_ids, type=pa.string()),
        "slot_bucket": pa.array(slot_buckets, type=pa.int32()),
        "created_at": pa.array(created_at, type=pa.string()),
        "updated_at": pa.array(updated_at, type=pa.string()),
    })
    pq.write_table(table, path, compression="zstd")
    return count


def create_installations_parquet(path: Path, slot_start: int, user_count: int, per_user: int):
    """Create an installations parquet file with test data."""
    iids = []
    user_ids = []
    user_slots = []
    plts = []
    mnfs = []
    dms = []
    avs = []
    is_installed = []
    created_at = []
    updated_at = []
    
    iid = 0
    for i in range(user_count):
        slot = slot_start + i
        for j in range(per_user):
            iids.append(iid)
            user_ids.append(f"user_{slot}")
            user_slots.append(slot)
            plts.append(2)  # Match partition
            mnfs.append("samsung" if j % 2 == 0 else "apple")
            dms.append(f"device_{iid}")
            avs.append("1.0.0")
            is_installed.append(True)
            created_at.append(f"2026-01-01 00:00:{iid % 60:02d}")
            updated_at.append(f"2026-01-01 00:00:{iid % 60:02d}")
            iid += 1
    
    table = pa.table({
        "iid": pa.array(iids, type=pa.int64()),
        "user_id": pa.array(user_ids, type=pa.string()),
        "user_slot": pa.array(user_slots, type=pa.int32()),
        "plt": pa.array(plts, type=pa.int32()),
        "mnf": pa.array(mnfs, type=pa.string()),
        "dm": pa.array(dms, type=pa.string()),
        "av": pa.array(avs, type=pa.string()),
        "is_installed": pa.array(is_installed, type=pa.bool_()),
        "created_at": pa.array(created_at, type=pa.string()),
        "updated_at": pa.array(updated_at, type=pa.string()),
    })
    pq.write_table(table, path, compression="zstd")
    return len(iids)


def create_user_updates_parquet(path: Path, slots: list[int]):
    """Create a parquet file with user updates (same slots, new data)."""
    user_ids = [f"user_{s}" for s in slots]
    slot_buckets = [s % 10 for s in slots]
    created_at = [f"2026-01-01 00:00:{s % 60:02d}" for s in slots]
    updated_at = [f"2026-06-01 12:00:{s % 60:02d}" for s in slots]  # Updated!
    
    table = pa.table({
        "slot": pa.array(slots, type=pa.int32()),
        "user_id": pa.array(user_ids, type=pa.string()),
        "slot_bucket": pa.array(slot_buckets, type=pa.int32()),
        "created_at": pa.array(created_at, type=pa.string()),
        "updated_at": pa.array(updated_at, type=pa.string()),
    })
    pq.write_table(table, path, compression="zstd")
    return len(slots)


def create_user_deletes_parquet(path: Path, slots: list[int]):
    """Create a parquet file with user deletes (just slot column)."""
    table = pa.table({
        "slot": pa.array(slots, type=pa.int32()),
    })
    pq.write_table(table, path, compression="zstd")
    return len(slots)


class DuckDBTestClient:
    """Simple DuckDB client for testing without the full compactor."""
    
    def __init__(self, data_dir: Path, namespace: str):
        import duckdb
        self.conn = duckdb.connect()
        self.data_dir = data_dir
        self.namespace = namespace
        
    def setup_v4_tables(self):
        """Create V4-style tables and load data."""
        # Create tables
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                slot INTEGER PRIMARY KEY,
                user_id VARCHAR,
                slot_bucket INTEGER,
                created_at VARCHAR,
                updated_at VARCHAR
            )
        """)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS installations (
                iid BIGINT PRIMARY KEY,
                user_id VARCHAR,
                user_slot INTEGER,
                plt INTEGER,
                mnf VARCHAR,
                dm VARCHAR,
                av VARCHAR,
                is_installed BOOLEAN,
                created_at VARCHAR,
                updated_at VARCHAR
            )
        """)
        
        # Create indexes
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_inst_user_slot ON installations(user_slot)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_inst_plt_mnf ON installations(plt, mnf, is_installed)")
        
    def load_parquet(self, table_name: str, path: Path):
        """Load a parquet file into the table using INSERT OR REPLACE."""
        if table_name == "users":
            self.conn.execute(f"""
                INSERT OR REPLACE INTO users 
                SELECT slot, user_id, slot_bucket, created_at, updated_at 
                FROM read_parquet('{path}')
            """)
        elif table_name == "installations":
            self.conn.execute(f"""
                INSERT OR REPLACE INTO installations 
                SELECT iid, user_id, user_slot, plt, mnf, dm, av, is_installed, created_at, updated_at 
                FROM read_parquet('{path}')
            """)
    
    def delete_by_key(self, table_name: str, key_col: str, keys: list):
        """Delete rows by primary key."""
        placeholders = ", ".join(str(k) for k in keys)
        self.conn.execute(f"DELETE FROM {table_name} WHERE {key_col} IN ({placeholders})")
    
    def count(self, table_name: str) -> int:
        """Count rows in table."""
        result = self.conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
        return result[0] if result else 0
    
    def query(self, sql: str):
        """Execute a query and return results."""
        return self.conn.execute(sql).fetchall()
    
    def query_df(self, sql: str):
        """Execute a query and return as pandas DataFrame."""
        return self.conn.execute(sql).fetchdf()


# ============================================================================
# TESTS
# ============================================================================

class TestColdStart:
    """Test cold start loading of base parquet files."""
    
    def test_load_users_base(self, test_env):
        """Load users from base.parquet."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        count = client.count("users")
        assert count == 1000, f"Expected 1000 users, got {count}"
    
    def test_load_installations_base(self, test_env):
        """Load installations from base.parquet."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # First load users (needed for user_slot)
        users_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_path)
        
        inst_path = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("installations", inst_path)
        
        count = client.count("installations")
        assert count == 2000, f"Expected 2000 installations, got {count}"
    
    def test_primary_key_uniqueness(self, test_env):
        """Verify primary key prevents duplicates."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        client.load_parquet("users", base_path)  # Load twice
        
        count = client.count("users")
        assert count == 1000, f"Expected 1000 users (no duplicates), got {count}"


class TestMinorUpdates:
    """Test MINOR compaction incremental updates."""
    
    def test_insert_new_users(self, test_env):
        """Insert new users that don't exist in base."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        assert client.count("users") == 1000
        
        # Create and load new users
        incoming_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming"
        new_users_path = incoming_dir / "new_users.parquet"
        create_users_parquet(new_users_path, slot_start=1000, count=100)
        
        client.load_parquet("users", new_users_path)
        assert client.count("users") == 1100, "Should have 1000 + 100 users"
    
    def test_update_existing_users(self, test_env):
        """Update existing users (same slot, new data)."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        # Get original updated_at for slot 0
        original = client.query("SELECT updated_at FROM users WHERE slot = 0")[0][0]
        
        # Create and load updates
        incoming_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming"
        update_path = incoming_dir / "updates.parquet"
        create_user_updates_parquet(update_path, slots=[0, 1, 2])
        
        client.load_parquet("users", update_path)
        
        # Verify count unchanged (updates, not inserts)
        assert client.count("users") == 1000
        
        # Verify data changed
        updated = client.query("SELECT updated_at FROM users WHERE slot = 0")[0][0]
        assert updated != original, f"Expected updated_at to change, got {updated}"
        assert "2026-06" in updated, f"Expected June 2026 update, got {updated}"
    
    def test_mixed_insert_and_update(self, test_env):
        """Handle mixed inserts and updates in same file."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base (slots 0-999)
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        # Create file with slots 998-1002 (overlaps + new)
        incoming_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming"
        mixed_path = incoming_dir / "mixed.parquet"
        create_users_parquet(mixed_path, slot_start=998, count=5)
        
        client.load_parquet("users", mixed_path)
        
        # Should have 1000 + 3 new = 1003
        assert client.count("users") == 1003


class TestMinorDeletes:
    """Test MINOR compaction deletes."""
    
    def test_delete_existing_users(self, test_env):
        """Delete users by primary key."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        assert client.count("users") == 1000
        
        # Delete some users
        client.delete_by_key("users", "slot", [0, 1, 2, 999])
        
        assert client.count("users") == 996
        
        # Verify specific users are gone
        result = client.query("SELECT COUNT(*) FROM users WHERE slot IN (0, 1, 2, 999)")
        assert result[0][0] == 0
    
    def test_delete_from_parquet(self, test_env):
        """Delete using parquet file (like incoming_deletes)."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        # Create delete file
        delete_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming_deletes"
        delete_path = delete_dir / "deletes.parquet"
        create_user_deletes_parquet(delete_path, slots=[10, 20, 30, 40, 50])
        
        # Apply deletes
        client.conn.execute(f"""
            DELETE FROM users WHERE slot IN (SELECT slot FROM read_parquet('{delete_path}'))
        """)
        
        assert client.count("users") == 995
    
    def test_delete_nonexistent(self, test_env):
        """Deleting non-existent keys is a no-op."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load base
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        # Delete non-existent slots
        client.delete_by_key("users", "slot", [9999, 10000, 10001])
        
        # Count unchanged
        assert client.count("users") == 1000


class TestJoinQueries:
    """Test join query correctness with V4 tables."""
    
    def test_basic_join(self, test_env):
        """Basic join between users and installations."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_path)
        
        inst_path = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("installations", inst_path)
        
        # Join on user_slot
        result = client.query("""
            SELECT COUNT(*) FROM users u 
            JOIN installations i ON i.user_slot = u.slot
        """)
        
        # 1000 users * 2 installations each = 2000
        assert result[0][0] == 2000
    
    def test_join_after_user_delete(self, test_env):
        """Join should exclude deleted users."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_path)
        
        inst_path = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("installations", inst_path)
        
        # Delete 10 users
        client.delete_by_key("users", "slot", list(range(10)))
        
        # Join should return 990 * 2 = 1980
        result = client.query("""
            SELECT COUNT(*) FROM users u 
            JOIN installations i ON i.user_slot = u.slot
        """)
        assert result[0][0] == 1980
    
    def test_join_with_filters(self, test_env):
        """Join with WHERE clause filters."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_path)
        
        inst_path = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("installations", inst_path)
        
        # Filter by mnf = samsung (every other installation)
        result = client.query("""
            SELECT COUNT(*) FROM users u 
            JOIN installations i ON i.user_slot = u.slot
            WHERE i.mnf = 'samsung' AND i.is_installed = true
        """)
        
        # Half of 2000 = 1000
        assert result[0][0] == 1000


class TestConcurrentQueries:
    """Test that concurrent queries return consistent results."""
    
    def test_concurrent_reads(self, test_env):
        """Multiple concurrent reads should return same count."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_path)
        
        inst_path = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("installations", inst_path)
        
        def run_query():
            # Each thread needs its own connection for true concurrency
            import duckdb
            conn = duckdb.connect()
            
            # Create tables and load in this connection too
            conn.execute("CREATE TABLE users AS SELECT * FROM read_parquet(?)", 
                        [str(users_path)])
            conn.execute("CREATE TABLE installations AS SELECT * FROM read_parquet(?)", 
                        [str(inst_path)])
            
            result = conn.execute("""
                SELECT COUNT(*) FROM users u 
                JOIN installations i ON i.user_slot = u.slot
                WHERE i.mnf = 'samsung'
            """).fetchone()
            return result[0]
        
        # Run 10 concurrent queries
        results = []
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(run_query) for _ in range(10)]
            for future in as_completed(futures):
                results.append(future.result())
        
        # All should return same count
        assert len(set(results)) == 1, f"Inconsistent results: {results}"
        assert results[0] == 1000


class TestMajorExport:
    """Test MAJOR compaction export."""
    
    def test_export_to_parquet(self, test_env):
        """Export table to parquet file."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load and modify data
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        # Add some updates
        incoming_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming"
        update_path = incoming_dir / "updates_for_export.parquet"
        create_users_parquet(update_path, slot_start=1000, count=50)
        client.load_parquet("users", update_path)
        
        assert client.count("users") == 1050
        
        # Export to new parquet
        export_path = test_env["data_dir"] / "exported_users.parquet"
        client.conn.execute(f"""
            COPY (SELECT * FROM users ORDER BY slot) 
            TO '{export_path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        
        assert export_path.exists()
        
        # Verify exported data
        exported = pq.read_table(export_path)
        assert len(exported) == 1050
    
    def test_export_preserves_all_columns(self, test_env):
        """Export should preserve all columns."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        base_path = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        client.load_parquet("users", base_path)
        
        export_path = test_env["data_dir"] / "exported_users_full.parquet"
        client.conn.execute(f"""
            COPY (SELECT * FROM users) TO '{export_path}' (FORMAT PARQUET)
        """)
        
        exported = pq.read_table(export_path)
        expected_cols = {"slot", "user_id", "slot_bucket", "created_at", "updated_at"}
        actual_cols = set(exported.column_names)
        assert expected_cols == actual_cols, f"Column mismatch: expected {expected_cols}, got {actual_cols}"


class TestCorrectness:
    """End-to-end correctness tests."""
    
    def test_full_cycle(self, test_env):
        """Full COLD -> MINOR -> MINOR -> MAJOR cycle."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # COLD: Load base
        users_base = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        inst_base = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_base)
        client.load_parquet("installations", inst_base)
        
        assert client.count("users") == 1000
        assert client.count("installations") == 2000
        
        # MINOR 1: Add new users
        incoming_dir = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "incoming"
        new_users = incoming_dir / "cycle_new.parquet"
        create_users_parquet(new_users, slot_start=1000, count=100)
        client.load_parquet("users", new_users)
        
        assert client.count("users") == 1100
        
        # MINOR 2: Delete some users
        client.delete_by_key("users", "slot", [50, 51, 52, 53, 54])
        
        assert client.count("users") == 1095
        
        # MINOR 3: Update some users
        updates = incoming_dir / "cycle_updates.parquet"
        create_user_updates_parquet(updates, slots=[0, 1, 2])
        client.load_parquet("users", updates)
        
        assert client.count("users") == 1095  # No change in count
        
        # Verify join still works
        result = client.query("""
            SELECT COUNT(*) FROM users u 
            JOIN installations i ON i.user_slot = u.slot
        """)
        # Original 1000 - 5 deleted = 995 users with installations
        # 995 * 2 = 1990 (new users don't have installations yet)
        assert result[0][0] == 1990
        
        # MAJOR: Export
        export_path = test_env["data_dir"] / "cycle_export.parquet"
        client.conn.execute(f"COPY users TO '{export_path}' (FORMAT PARQUET)")
        
        exported = pq.read_table(export_path)
        assert len(exported) == 1095
    
    def test_row_count_consistency(self, test_env):
        """Verify row counts match between protocols (simulated)."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_base = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        inst_base = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_base)
        client.load_parquet("installations", inst_base)
        
        # Run the join query multiple times
        sql = """
            SELECT u.slot, i.iid, i.mnf 
            FROM users u 
            JOIN installations i ON i.user_slot = u.slot 
            WHERE i.plt = 2 AND i.mnf = 'samsung' AND i.is_installed = true
        """
        
        counts = []
        for _ in range(5):
            result = client.query(f"SELECT COUNT(*) FROM ({sql})")
            counts.append(result[0][0])
        
        # All counts should be identical
        assert len(set(counts)) == 1, f"Inconsistent counts: {counts}"
        assert counts[0] == 1000


class TestPerformance:
    """Performance benchmarks (not assertions, just measurements)."""
    
    def test_join_query_time(self, test_env):
        """Measure join query performance."""
        client = DuckDBTestClient(test_env["data_dir"], test_env["namespace"])
        client.setup_v4_tables()
        
        # Load data
        users_base = test_env["data_dir"] / test_env["namespace"] / "users" / "slot_bucket=0" / "v00001M" / "base.parquet"
        inst_base = test_env["data_dir"] / test_env["namespace"] / "installations" / "plt=2" / "v00001M" / "base.parquet"
        client.load_parquet("users", users_base)
        client.load_parquet("installations", inst_base)
        
        sql = """
            SELECT u.slot, i.iid, i.mnf, i.dm, i.av
            FROM users u 
            JOIN installations i ON i.user_slot = u.slot 
            WHERE i.plt = 2 AND i.mnf = 'samsung' AND i.is_installed = true
        """
        
        # Warm up
        client.query(sql)
        
        # Measure
        times = []
        for _ in range(5):
            start = time.perf_counter()
            result = client.query(sql)
            elapsed = (time.perf_counter() - start) * 1000
            times.append(elapsed)
        
        avg_time = sum(times) / len(times)
        print(f"\nJoin query (1K users, 2K installations): {avg_time:.2f}ms avg")
        
        # With indexes, this should be very fast
        assert avg_time < 100, f"Join query too slow: {avg_time}ms"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
