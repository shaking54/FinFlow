"""
Merchant Processor for CDC Events
Handles merchant data changes from OLTP to OLAP
"""

from datetime import datetime
from .base_processor import BaseProcessor


class MerchantProcessor(BaseProcessor):
    """Process merchant CDC events"""
    
    def __init__(self, db_connection):
        super().__init__(db_connection)
        self.table = 'olap.stg_merchants'
    
    def process_event(self, event):
        """
        Process a merchant CDC event
        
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
                    merchant_id = payload['before'].get('merchant_id')
                    return self.delete(self.table, 'merchant_id', merchant_id)
            
            elif operation in ['INSERT', 'UPDATE']:
                # Handle insert/update operations
                if payload['after']:
                    data = self._prepare_merchant_data(payload['after'], operation, payload)
                    return self.upsert(self.table, data, 'merchant_id')
            
            return True
            
        except Exception as e:
            print(f"Error processing merchant event: {e}")
            return False
    
    def _prepare_merchant_data(self, after_data, operation, payload):
        """
        Prepare merchant data for insertion into staging table
        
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
            source_created_at = datetime.fromtimestamp(source_created_at / 1000000)
        
        if isinstance(source_updated_at, str):
            source_updated_at = datetime.fromisoformat(source_updated_at.replace('Z', '+00:00'))
        elif isinstance(source_updated_at, int):
            source_updated_at = datetime.fromtimestamp(source_updated_at / 1000000)
        
        data = {
            'merchant_id': after_data.get('merchant_id'),
            'name': after_data.get('name'),
            'category': after_data.get('category'),
            'location': after_data.get('location'),
            'source_created_at': source_created_at,
            'source_updated_at': source_updated_at,
            'cdc_operation': operation,
            'cdc_timestamp': datetime.fromtimestamp(payload['ts_ms'] / 1000) if payload.get('ts_ms') else datetime.now(),
            'loaded_at': datetime.now()
        }
        
        return data

