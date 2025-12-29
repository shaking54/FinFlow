"""
Account Processor for CDC Events
Handles account data changes from OLTP to OLAP
"""

from datetime import datetime
from .base_processor import BaseProcessor


class AccountProcessor(BaseProcessor):
    """Process account CDC events"""
    
    def __init__(self, db_connection):
        super().__init__(db_connection)
        self.table = 'olap.stg_accounts'
    
    def process_event(self, event):
        """
        Process an account CDC event
        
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
                    account_id = payload['before'].get('account_id')
                    return self.delete(self.table, 'account_id', account_id)
            
            elif operation in ['INSERT', 'UPDATE']:
                # Handle insert/update operations
                if payload['after']:
                    data = self._prepare_account_data(payload['after'], operation, payload)
                    return self.upsert(self.table, data, 'account_id')
            
            return True
            
        except Exception as e:
            print(f"Error processing account event: {e}")
            return False
    
    def _prepare_account_data(self, after_data, operation, payload):
        """
        Prepare account data for insertion into staging table
        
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
        
        # Handle balance - may be string, int, or float
        balance = after_data.get('balance')
        if balance is not None:
            try:
                if isinstance(balance, str):
                    # Try to decode if it's base64 or other encoding
                    try:
                        import base64
                        # Deb ezium may encode decimals in various ways
                        # For now, skip invalid string values
                        balance = float(balance) if balance.replace('.', '').replace('-', '').isdigit() else None
                    except:
                        balance = None
                elif isinstance(balance, (int, float)):
                    balance = float(balance)
            except:
                balance = None
        
        data = {
            'account_id': after_data.get('account_id'),
            'customer_id': after_data.get('customer_id'),
            'account_type': after_data.get('account_type'),
            'balance': balance,
            'status': after_data.get('status'),
            'source_created_at': source_created_at,
            'source_updated_at': source_updated_at,
            'cdc_operation': operation,
            'cdc_timestamp': datetime.fromtimestamp(payload['ts_ms'] / 1000) if payload.get('ts_ms') else datetime.now(),
            'loaded_at': datetime.now()
        }
        
        return data

