import json
import os
import grpc
import transaction_pb2
import transaction_pb2_grpc

class Participant(transaction_pb2_grpc.TransactionServiceServicer):
    def __init__(self, node_id):
        self.node_id = node_id
        self.log_file = f"logs/{self.node_id}.log"
        self.data = {"item1": ("InitialVal", 1)} 
        self.prepared_txns = {} 
        
        # Trigger recovery on startup
        self.recover()

    def recover(self):
        if not os.path.exists(self.log_file):
            return

        print(f"[{self.node_id}] Checking logs for recovery...")
        
        pending_txns = {} # txn_id -> write_set

        # 1. Parse log to find 'In-Doubt' transactions (PREPARED but no final state)
        with open(self.log_file, "r") as f:
            for line in f:
                entry = json.loads(line)
                t_id = entry["txn_id"]
                state = entry["state"]
                
                if state == "PREPARED":
                    pending_txns[t_id] = entry.get("write_set")
                elif state in ["COMMITTED", "ABORTED"]:
                    if t_id in pending_txns:
                        del pending_txns[t_id]

        # 2. Resolve pending transactions
        if not pending_txns:
            print(f"[{self.node_id}] No recovery needed. Local state is consistent.")
            return

        print(f"[{self.node_id}] Found {len(pending_txns)} pending transactions. Querying Coordinator...")
        
        # Connect to Coordinator
        with grpc.insecure_channel('localhost:9000') as channel:
            stub = transaction_pb2_grpc.CoordinatorServiceStub(channel)
            
            for t_id, write_set in pending_txns.items():
                try:
                    response = stub.QueryDecision(transaction_pb2.DecisionRequest(txn_id=t_id))
                    
                    if response.decision == "COMMIT":
                        self.apply_commit(t_id, write_set)
                        print(f"[{self.node_id}] Recovered: Txn {t_id} COMMITTED.")
                    else:
                        # If ABORT or UNKNOWN (presumed abort for safety)
                        self.apply_abort(t_id)
                        print(f"[{self.node_id}] Recovered: Txn {t_id} ABORTED.")
                except Exception as e:
                    print(f"[{self.node_id}] Could not reach Coordinator for {t_id}. Still in-doubt.")

    def apply_commit(self, txn_id, write_set):
        # Helper to apply data and log
        for item_data in write_set:
            # item_data is the string value from log, reconstruct if needed
            self.data["item1"] = (item_data, self.data["item1"][1] + 1)
        
        with open(self.log_file, "a") as f:
            f.write(json.dumps({"txn_id": txn_id, "state": "COMMITTED"}) + "\n")

    def apply_abort(self, txn_id):
        with open(self.log_file, "a") as f:
            f.write(json.dumps({"txn_id": txn_id, "state": "ABORTED"}) + "\n")