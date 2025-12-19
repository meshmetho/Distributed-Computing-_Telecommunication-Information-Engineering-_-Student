import grpc
import transaction_pb2
import transaction_pb2_grpc
from concurrent import futures
import json

PARTICIPANTS = {"P1": "localhost:50051", "P2": "localhost:50052"}
COORD_PORT = 9000

class Coordinator(transaction_pb2_grpc.CoordinatorServiceServicer):
    
    def InitiateTransaction(self, request, context):
        """
        This is the listener that the Client calls.
        It triggers the 2PC flow.
        """
        txn_id = request.txn_id
        read_set = request.read_set
        write_set = request.write_set
        
        # Trigger the 2PC logic
        decision = self.run_2pc(txn_id, read_set, write_set)
        
        success = True if decision == "COMMIT" else False
        return transaction_pb2.AckResponse(success=success)

    def run_2pc(self, txn_id, read_set, write_set):
        print(f"\n[Coordinator] Starting 2PC for {txn_id}")
        votes = []

        # --- PHASE 1: PREPARE (Voting) ---
        for name, addr in PARTICIPANTS.items():
            try:
                channel = grpc.insecure_channel(addr)
                stub = transaction_pb2_grpc.TransactionServiceStub(channel)
                
                # Send Prepare request to Participant
                response = stub.Prepare(transaction_pb2.PrepareRequest(
                    txn_id=txn_id, read_set=read_set, write_set=write_set), timeout=2)
                votes.append(response.is_ready)
            except Exception as e:
                print(f"[Coordinator] Participant {name} failed to respond: {e}")
                votes.append(False)

        # GLOBAL DECISION
        decision = "COMMIT" if all(votes) and votes else "ABORT"
        print(f"[Coordinator] Decision: {decision}")

        # LOG DECISION (Fault Tolerance)
        with open("logs/Coordinator.log", "a") as f:
            f.write(json.dumps({"txn_id": txn_id, "decision": decision}) + "\n")

        # --- PHASE 2: COMMIT/ABORT ---
        for name, addr in PARTICIPANTS.items():
            try:
                channel = grpc.insecure_channel(addr)
                stub = transaction_pb2_grpc.TransactionServiceStub(channel)
                req = transaction_pb2.DecisionRequest(txn_id=txn_id)
                if decision == "COMMIT":
                    stub.Commit(req)
                else:
                    stub.Abort(req)
            except Exception as e:
                print(f"[Coordinator] Failed to send {decision} to {name}: {e}")
        
        return decision

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    transaction_pb2_grpc.add_CoordinatorServiceServicer_to_server(Coordinator(), server)
    server.add_insecure_port(f'[::]:{COORD_PORT}')
    server.start()
    print(f"Coordinator listening for Client requests on port {COORD_PORT}...")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()