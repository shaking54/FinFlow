"""
Transaction Processor for CDC Events
Handles transaction data changes from OLTP to OLAP
"""

from datetime import datetime
from .base_processor import BaseProcessor


class TransactionProcessor(BaseProcessor):
    """Process transaction CDC events"""
    
    def __init__(self, db_connection):
        super().__init__(db_connection)
        self.table = 'olap.stg_transactions'
    
    def process_event(self, event):
        """
        Process a transaction CDC event
        
        Args:
            event: CDC event data from Kafka
        
        Returns:
            bool: True if processing was successful
        """
        try:
            operation = self.extract_operation(event)
            payload = self.extract_payload(event)
            
            if operation == 'DELETE':
                # Handle delete operation (rare for transactions)
                if payload['before']:
                    transaction_id = payload['before'].get('transaction_id')
                    return self.delete(self.table, 'transaction_id', transaction_id)
            
            elif operation in ['INSERT', 'UPDATE']:
                # Handle insert/update operations
                if payload['after']:
                    data = self._prepare_transaction_data(payload['after'], operation, payload)
                    return self.upsert(self.table, data, 'transaction_id')
            
            return True
            
        except Exception as e:
            print(f"Error processing transaction event: {e}")
            return False
    
    def _prepare_transaction_data(self, after_data, operation, payload):
        """
        Prepare transaction data for insertion into staging table
        
        Args:
            after_data: The 'after' state from CDC event
            operation: Operation type
            payload: Full payload data
        
        Returns:
            dict: Prepared data for insertion
        """
        # Extract timestamp from source
        transaction_date = after_data.get('transaction_date')
        source_created_at = after_data.get('created_at')
        source_updated_at = after_data.get('updated_at')
        
        # Parse timestamps - may be string, int (microseconds), or already datetime
        if isinstance(transaction_date, str):
            transaction_date = datetime.fromisoformat(transaction_date.replace('Z', '+00:00'))
        elif isinstance(transaction_date, int):
            transaction_date = datetime.fromtimestamp(transaction_date / 1000000)
        
        if isinstance(source_created_at, str):
            source_created_at = datetime.fromisoformat(source_created_at.replace('Z', '+00:00'))
        elif isinstance(source_created_at, int):
            source_created_at = datetime.fromtimestamp(source_created_at / 1000000)
        
        if isinstance(source_updated_at, str):
            source_updated_at = datetime.fromisoformat(source_updated_at.replace('Z', '+00:00'))
        elif isinstance(source_updated_at, int):
            source_updated_at = datetime.fromtimestamp(source_updated_at / 1000000)
        
        # Handle amount - may be string, int, or float (same issue as balance in accounts)
        amount = after_data.get('amount')
        if amount is not None:
            try:
                if isinstance(amount, str):
                    # Skip invalid string values (base64 encoded or other)
                    amount = float(amount) if amount.replace('.', '').replace('-', '').isdigit() else None
                elif isinstance(amount, (int, float)):
                    amount = float(amount)
            except:
                amount = None
        
        data = {
            'transaction_id': after_data.get('transaction_id'),
            'account_id': after_data.get('account_id'),
            'merchant_id': after_data.get('merchant_id'),
            'transaction_date': transaction_date,
            'amount': amount,
            'transaction_type': after_data.get('transaction_type'),
            'status': after_data.get('status'),
            'description': after_data.get('description'),
            'source_created_at': source_created_at,
            'source_updated_at': source_updated_at,
            'cdc_operation': operation,
            'cdc_timestamp': datetime.fromtimestamp(payload['ts_ms'] / 1000) if payload.get('ts_ms') else datetime.now(),
            'loaded_at': datetime.now()
        }
        
        return data

