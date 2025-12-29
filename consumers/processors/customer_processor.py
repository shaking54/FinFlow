"""
Customer Processor for CDC Events
Handles customer data changes from OLTP to OLAP
"""

from datetime import datetime
from .base_processor import BaseProcessor


class CustomerProcessor(BaseProcessor):
    """Process customer CDC events"""
    
    def __init__(self, db_connection):
        super().__init__(db_connection)
        self.table = 'olap.stg_customers'
    
    def process_event(self, event):
        """
        Process a customer CDC event
        
        Args:
            event: CDC event data from Kafka
        
        Returns:
            bool: True if processing was successful
        """
        try:
            operation = self.extract_operation(event)
            payload = self.extract_payload(event)
            
            if operation == 'DELETE':
                # Handle delete operation
                if payload['before']:
                    customer_id = payload['before'].get('customer_id')
                    return self.delete(self.table, 'customer_id', customer_id)
            
            elif operation in ['INSERT', 'UPDATE']:
                # Handle insert/update operations
                if payload['after']:
                    data = self._prepare_customer_data(payload['after'], operation, payload)
                    return self.upsert(self.table, data, 'customer_id')
            
            return True
            
        except Exception as e:
            print(f"Error processing customer event: {e}")
            return False
    
    def _prepare_customer_data(self, after_data, operation, payload):
        """
        Prepare customer data for insertion into staging table
        
        Args:
            after_data: The 'after' state from CDC event
            operation: Operation type
            payload: Full payload data
        
        Returns:
            dict: Prepared data for insertion
        """
        # Extract timestamp from source
        source_created_at = after_data.get('created_at')
        source_updated_at = after_data.get('updated_at')
        
        # Parse timestamps - may be string, int (microseconds), or already datetime
        if isinstance(source_created_at, str):
            source_created_at = datetime.fromisoformat(source_created_at.replace('Z', '+00:00'))
        elif isinstance(source_created_at, int):
            # Debezium sends timestamps as microseconds since epoch
            source_created_at = datetime.fromtimestamp(source_created_at / 1000000)
        
        if isinstance(source_updated_at, str):
            source_updated_at = datetime.fromisoformat(source_updated_at.replace('Z', '+00:00'))
        elif isinstance(source_updated_at, int):
            # Debezium sends timestamps as microseconds since epoch
            source_updated_at = datetime.fromtimestamp(source_updated_at / 1000000)
        
        # Handle dob which may be integer (days since epoch) or date string
        dob = after_data.get('dob')
        if isinstance(dob, int):
            # Convert days since Unix epoch to date
            from datetime import date, timedelta
            dob = date(1970, 1, 1) + timedelta(days=dob)
        elif isinstance(dob, str):
            try:
                dob = datetime.fromisoformat(dob).date()
            except:
                dob = None
        
        data = {
            'customer_id': after_data.get('customer_id'),
            'name': after_data.get('name'),
            'email': after_data.get('email'),
            'phone': after_data.get('phone'),
            'dob': dob,
            'country': after_data.get('country'),
            'source_created_at': source_created_at,
            'source_updated_at': source_updated_at,
            'cdc_operation': operation,
            'cdc_timestamp': datetime.fromtimestamp(payload['ts_ms'] / 1000) if payload.get('ts_ms') else datetime.now(),
            'loaded_at': datetime.now()
        }
        
        return data

