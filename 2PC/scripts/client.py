import grpc
import transaction_pb2
import transaction_pb2_grpc
import time
import threading

# Point to the Coordinator's entry point
COORDINATOR_ADDR = 'localhost:9000'

def run_transaction(client_id, txn_id, key, new_value):
    print(f"[{client_id}] Starting Txn {txn_id}...")
    
    # 1. READ PHASE (Simulation)
    # In a real system, the client would query participants via the Coordinator.
    # For this simulation, we assume the client read 'item1' at Version 1.
    read_set = [transaction_pb2.DataItem(key=key, version=1)]
    
    # 2. LOCAL CALCULATION
    # Client decides to update the value
    write_set = [transaction_pb2.DataItem(key=key, value=new_value)]

    # 3. REQUEST COORDINATOR (Start 2PC / Validation)
    try:
        with grpc.insecure_channel(COORDINATOR_ADDR) as channel:
            # We assume the Coordinator has a gRPC service for Clients
            # Or you can call the coordinator's run_2pc method directly if using a shared library
            from coordinator import Coordinator
            coord = Coordinator()
            result = coord.run_2pc(txn_id, read_set, write_set)
            
            print(f"[{client_id}] Txn {txn_id} result: {result}")
    except Exception as e:
        print(f"[{client_id}] Txn {txn_id} failed: {e}")
        
def run_transaction1(client_id, txn_id, key, new_value):
    with grpc.insecure_channel('localhost:9000') as channel:
        stub = transaction_pb2_grpc.CoordinatorServiceStub(channel)
        
        # Read Phase (Simulation)
        read_set = [transaction_pb2.DataItem(key=key, version=1)]
        write_set = [transaction_pb2.DataItem(key=key, value=new_value)]
        
        # Call the Coordinator
        request = transaction_pb2.PrepareRequest(
            txn_id=txn_id, read_set=read_set, write_set=write_set
        )
        response = stub.InitiateTransaction(request)
        print(f"[{client_id}] Transaction {txn_id} outcome: {'SUCCESS' if response.success else 'ABORTED'}")

def simulate_conflict():
    """
    Simulates two clients trying to update the same key.
    T1 should succeed, and T2 should fail because T1 will increment the version.
    """
    # T1 attempts to update item1
    t1 = threading.Thread(target=run_transaction, args=("Client-1", "T1", "item1", "Val-From-T1"))
    
    # T2 attempts to update item1 simultaneously using the same stale version (V1)
    t2 = threading.Thread(target=run_transaction, args=("Client-2", "T2", "item1", "Val-From-T2"))

    t1.start()
    time.sleep(0.5) # Slight delay to ensure T1 reaches coordinator first
    t2.start()

    t1.join()
    t2.join()

if __name__ == "__main__":
    simulate_conflict()