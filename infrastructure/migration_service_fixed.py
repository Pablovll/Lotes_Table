# infrastructure/migration_service_fixed.py
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from typing import List, Dict
import pandas as pd
from core.interfaces import IMigrationService

class MigrationService(IMigrationService):
    def __init__(self, db_connection):
        self.db_connection = db_connection
        self.excluded_tables = {"LOTE_DATA", "LOTE_SUMMARY", "FactSamples", "Cycle_Events"}
    
    def get_tables_with_timestring(self) -> List[str]:
        """Get all tables that have a TimeString column"""
        try:
            with self.db_connection.engine.connect() as conn:
                result = conn.execute(text("""
                    SELECT DISTINCT t.TABLE_NAME
                    FROM INFORMATION_SCHEMA.TABLES t
                    INNER JOIN INFORMATION_SCHEMA.COLUMNS c 
                    ON t.TABLE_NAME = c.TABLE_NAME 
                    AND t.TABLE_SCHEMA = c.TABLE_SCHEMA
                    WHERE c.COLUMN_NAME = 'TimeString'
                    AND t.TABLE_TYPE = 'BASE TABLE'
                    AND t.TABLE_NAME NOT LIKE 'sys%'
                    AND t.TABLE_NAME NOT LIKE 'MS%'
                """))
                tables = [row[0] for row in result]
                # 🚫 Exclude LOTE tables
                return [t for t in tables if t not in self.excluded_tables]
        except SQLAlchemyError as e:
            print(f"Error getting tables with TimeString: {e}")
            return []
    
    def get_column_type(self, table_name: str, column_name: str = "TimeString") -> str:
        """Get the current data type of a column"""
        try:
            with self.db_connection.engine.connect() as conn:
                result = conn.execute(text(f"""
                    SELECT DATA_TYPE 
                    FROM INFORMATION_SCHEMA.COLUMNS 
                    WHERE TABLE_NAME = '{table_name}' 
                    AND COLUMN_NAME = '{column_name}'
                """))
                return result.scalar() or "unknown"
        except SQLAlchemyError as e:
            print(f"Error getting column type for {table_name}.{column_name}: {e}")
            return "unknown"
    
    def migrate_timestring_to_datetime(self) -> Dict[str, bool]:
        """Migrate all TimeString columns from char to datetime type"""
        results = {}
        tables = self.get_tables_with_timestring()
        
        for table_name in tables:
            try:
                current_type = self.get_column_type(table_name)
                print(f"Table: {table_name}, Current TimeString type: {current_type}")
                
                if current_type.lower() in ['varchar', 'char', 'nvarchar', 'nchar', 'text']:
                    # Use a single transaction for all operations
                    with self.db_connection.engine.begin() as conn:
                        # Step 1: Add a new datetime column
                        conn.execute(text(f"""
                            ALTER TABLE [{table_name}]
                            ADD TimeString_temp DATETIME
                        """))
                        
                        # Step 2: Convert and copy data using proper format
                        conn.execute(text(f"""
                            UPDATE [{table_name}]
                            SET TimeString_temp = TRY_CONVERT(DATETIME, TimeString, 103)
                            WHERE TRY_CONVERT(DATETIME, TimeString, 103) IS NOT NULL
                        """))
                        
                        # Step 3: Drop the old column
                        conn.execute(text(f"""
                            ALTER TABLE [{table_name}]
                            DROP COLUMN TimeString
                        """))
                        
                        # Step 4: Rename the new column (KEEP AS DATETIME)
                        conn.execute(text(f"""
                            EXEC sp_rename '{table_name}.TimeString_temp', 'TimeString', 'COLUMN'
                        """))
                    
                    print(f"✅ Successfully migrated {table_name}.TimeString to DATETIME")
                    results[table_name] = True
                
                elif current_type.lower() == 'datetime':
                    print(f"✅ {table_name}.TimeString is already DATETIME")
                    results[table_name] = True
                else:
                    print(f"⚠️ {table_name}.TimeString has unexpected type: {current_type}")
                    results[table_name] = False
                    
            except SQLAlchemyError as e:
                print(f"❌ Error migrating {table_name}: {e}")
                # Check if the temporary column exists and clean up if needed
                try:
                    with self.db_connection.engine.connect() as conn:
                        result = conn.execute(text(f"""
                            SELECT COUNT(*) 
                            FROM INFORMATION_SCHEMA.COLUMNS 
                            WHERE TABLE_NAME = '{table_name}' 
                            AND COLUMN_NAME = 'TimeString_temp'
                        """))
                        if result.scalar() > 0:
                            conn.execute(text(f"""
                                ALTER TABLE [{table_name}]
                                DROP COLUMN TimeString_temp
                            """))
                            print(f"Cleaned up temporary column in {table_name}")
                except:
                    pass
                
                results[table_name] = False
        
        return results
    
    def create_indexes_on_timestring(self) -> Dict[str, bool]:
        """Create indexes on TimeString columns with robust error handling"""
        results = {}
        tables = self.get_tables_with_timestring()
        
        for table_name in tables:
            try:
                print(f"🔍 Analyzing {table_name} for indexing...")
                
                # Step 1: Check table health before indexing
                health_check = self._check_table_health(table_name)
                if not health_check["healthy"]:
                    print(f"⚠️ Skipping {table_name}: {health_check['reason']}")
                    results[table_name] = False
                    continue
                
                # Step 2: Check if index already exists
                with self.db_connection.engine.connect() as conn:
                    result = conn.execute(text(f"""
                        SELECT COUNT(*) 
                        FROM sys.indexes 
                        WHERE object_id = OBJECT_ID('{table_name}') 
                        AND name = 'IX_{table_name}_TimeString'
                    """))
                    
                    if result.scalar() == 0:
                        # Step 3: Create index with error handling
                        try:
                            conn.execute(text(f"""
                                CREATE INDEX IX_{table_name}_TimeString 
                                ON [{table_name}] (TimeString)
                                WITH (ONLINE = ON, MAXDOP = 2)  -- Reduced parallelism for stability
                            """))
                            print(f"✅ Created non-clustered index on {table_name}.TimeString")
                            results[table_name] = True
                            
                        except SQLAlchemyError as index_error:
                            print(f"❌ Failed to create index on {table_name}: {index_error}")
                            
                            # Try fallback: Create without online operation
                            try:
                                conn.execute(text(f"""
                                    CREATE INDEX IX_{table_name}_TimeString 
                                    ON [{table_name}] (TimeString)
                                    WITH (MAXDOP = 1)  -- Single-threaded for stability
                                """))
                                print(f"✅ Created index (fallback method) on {table_name}.TimeString")
                                results[table_name] = True
                            except SQLAlchemyError as fallback_error:
                                print(f"❌ Fallback also failed for {table_name}: {fallback_error}")
                                results[table_name] = False
                    else:
                        print(f"✅ Index already exists on {table_name}.TimeString")
                        results[table_name] = True
                        
            except SQLAlchemyError as e:
                print(f"❌ Error processing {table_name} for indexing: {e}")
                results[table_name] = False
        
        return results
    
    def _check_table_health(self, table_name: str) -> Dict:
        """Check if table is suitable for indexing"""
        try:
            with self.db_connection.engine.connect() as conn:
                # Check 1: Table has data
                count_result = conn.execute(text(f"SELECT COUNT(*) FROM [{table_name}]"))
                row_count = count_result.scalar()
                if row_count == 0:
                    return {"healthy": False, "reason": "Table is empty"}
                
                # Check 2: TimeString column has valid data
                valid_dates_result = conn.execute(text(f"""
                    SELECT COUNT(*) 
                    FROM [{table_name}] 
                    WHERE TimeString IS NOT NULL 
                    AND ISDATE(TimeString) = 1
                """))
                valid_count = valid_dates_result.scalar()
                
                if valid_count == 0:
                    return {"healthy": False, "reason": "No valid TimeString values"}
                
                # Check 3: Check for duplicate timestamps (problematic for clustered index)
                duplicates_result = conn.execute(text(f"""
                    SELECT COUNT(*) 
                    FROM (
                        SELECT TimeString, COUNT(*) as cnt
                        FROM [{table_name}]
                        WHERE TimeString IS NOT NULL
                        GROUP BY TimeString
                        HAVING COUNT(*) > 1
                    ) as duplicates
                """))
                duplicate_count = duplicates_result.scalar()
                
                health_status = {
                    "healthy": True,
                    "row_count": row_count,
                    "valid_timestamps": valid_count,
                    "duplicate_timestamps": duplicate_count,
                    "valid_percentage": (valid_count / row_count) * 100
                }
                
                # Warn about potential issues but don't block indexing
                if health_status["valid_percentage"] < 80:
                    print(f"⚠️ Warning: Only {health_status['valid_percentage']:.1f}% valid timestamps in {table_name}")
                if duplicate_count > 0:
                    print(f"⚠️ Warning: {duplicate_count} duplicate timestamps in {table_name}")
                
                return health_status
                
        except SQLAlchemyError as e:
            return {"healthy": False, "reason": f"Health check failed: {e}"}

    def ensure_tables_ordered(self) -> Dict[str, bool]:
        """Enhanced table ordering with better error handling"""
        results = {}
        tables = self.get_tables_with_timestring()
        
        for table_name in tables:
            try:
                print(f"🔍 Checking clustered index for {table_name}...")
                
                # Skip tables with known issues
                health_check = self._check_table_health(table_name)
                if health_check.get("duplicate_timestamps", 0) > 0:
                    print(f"⚠️ Skipping clustered index on {table_name} - has duplicate timestamps")
                    results[table_name] = False
                    continue
                
                # Check existing indexes
                with self.db_connection.engine.connect() as conn:
                    # Check for primary key
                    pk_result = conn.execute(text(f"""
                        SELECT COUNT(*) 
                        FROM sys.indexes 
                        WHERE object_id = OBJECT_ID('{table_name}') 
                        AND is_primary_key = 1
                    """))
                    has_primary_key = pk_result.scalar() > 0
                    
                    if has_primary_key:
                        print(f"⚠️ {table_name} has primary key, skipping clustered index")
                        results[table_name] = True
                        continue
                    
                    # Check for existing clustered index
                    clustered_result = conn.execute(text(f"""
                        SELECT COUNT(*) 
                        FROM sys.indexes 
                        WHERE object_id = OBJECT_ID('{table_name}') 
                        AND name = 'IX_{table_name}_TimeString_Clustered'
                    """))
                    
                    if clustered_result.scalar() == 0:
                        try:
                            # Create clustered index with conservative settings
                            conn.execute(text(f"""
                                CREATE CLUSTERED INDEX IX_{table_name}_TimeString_Clustered 
                                ON [{table_name}] (TimeString)
                                WITH (MAXDOP = 1, SORT_IN_TEMPDB = ON)  -- Conservative settings
                            """))
                            print(f"✅ Created clustered index on {table_name}.TimeString")
                            results[table_name] = True
                            
                        except SQLAlchemyError as e:
                            print(f"❌ Failed to create clustered index on {table_name}: {e}")
                            # Try non-unique clustered index as fallback
                            try:
                                conn.execute(text(f"""
                                    CREATE CLUSTERED INDEX IX_{table_name}_TimeString_Clustered 
                                    ON [{table_name}] (TimeString)
                                    WITH (MAXDOP = 1, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON)
                                """))
                                print(f"✅ Created non-unique clustered index on {table_name}.TimeString")
                                results[table_name] = True
                            except SQLAlchemyError as fallback_error:
                                print(f"❌ Clustered index completely failed for {table_name}: {fallback_error}")
                                results[table_name] = False
                    else:
                        print(f"✅ Clustered index already exists on {table_name}.TimeString")
                        results[table_name] = True
                        
            except SQLAlchemyError as e:
                print(f"❌ Error ensuring ordering for {table_name}: {e}")
                results[table_name] = False
        
        return results