"""
Base Processor Class for CDC Events
All specific processors inherit from this base class
"""

from datetime import datetime
import psycopg2
from psycopg2.extras import execute_values


class BaseProcessor:
    """Base class for processing CDC events"""
    
    def __init__(self, db_connection):
        """
        Initialize the base processor
        
        Args:
            db_connection: psycopg2 database connection
        """
        self.conn = db_connection
        self.cursor = self.conn.cursor()
    
    def process_event(self, event):
        """
        Process a CDC event (to be implemented by subclasses)
        
        Args:
            event: CDC event data
        
        Returns:
            bool: True if processing was successful, False otherwise
        """
        raise NotImplementedError("Subclasses must implement process_event()")
    
    def extract_operation(self, event):
        """
        Extract the operation type from CDC event
        
        Args:
            event: CDC event data
        
        Returns:
            str: Operation type ('INSERT', 'UPDATE', 'DELETE')
        """
        # Debezium format includes operation in the payload
        operation = event.get('op', 'c')  # Default to 'c' (create)
        
        operation_map = {
            'c': 'INSERT',
            'u': 'UPDATE',
            'd': 'DELETE',
            'r': 'INSERT',  # Read (snapshot)
        }
        
        return operation_map.get(operation, 'INSERT')
    
    def extract_payload(self, event):
        """
        Extract the payload data from CDC event
        
        Args:
            event: CDC event data
        
        Returns:
            dict: Payload data (before and after values)
        """
        return {
            'before': event.get('before'),
            'after': event.get('after'),
            'source': event.get('source', {}),
            'ts_ms': event.get('ts_ms')
        }
    
    def upsert(self, table, data, conflict_column):
        """
        Perform upsert (INSERT or UPDATE) operation
        
        Args:
            table: Table name
            data: Dictionary of column:value pairs
            conflict_column: Column to check for conflicts
        
        Returns:
            bool: True if successful
        """
        try:
            # Build the INSERT query with ON CONFLICT
            columns = ', '.join(data.keys())
            placeholders = ', '.join(['%s'] * len(data))
            values = list(data.values())
            
            # Build UPDATE SET clause (exclude conflict column)
            update_set = ', '.join([f"{k} = EXCLUDED.{k}" for k in data.keys() if k != conflict_column])
            
            query = f"""
                INSERT INTO {table} ({columns})
                VALUES ({placeholders})
                ON CONFLICT ({conflict_column})
                DO UPDATE SET {update_set}
            """
            
            self.cursor.execute(query, values)
            self.conn.commit()
            return True
            
        except Exception as e:
            print(f"✗ Error in upsert to {table}: {e}", flush=True)
            import traceback
            traceback.print_exc()
            self.conn.rollback()
            return False
    
    def delete(self, table, column, value):
        """
        Perform soft delete (mark as deleted)
        
        Args:
            table: Table name
            column: Column to match
            value: Value to match
        
        Returns:
            bool: True if successful
        """
        try:
            query = f"""
                UPDATE {table}
                SET cdc_operation = 'DELETE', loaded_at = %s
                WHERE {column} = %s
            """
            
            self.cursor.execute(query, (datetime.now(), value))
            self.conn.commit()
            return True
            
        except Exception as e:
            print(f"Error in delete from {table}: {e}")
            self.conn.rollback()
            return False
    
    def close(self):
        """Close database cursor"""
        if self.cursor:
            self.cursor.close()

