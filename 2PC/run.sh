#!/bin/bash

# --- Configuration ---
SCRIPTS_DIR="./scripts"
PROTO_DIR="./proto"
LOGS_DIR="./logs"
VENV_DIR="./venv"

# --- 1. Fix Virtual Environment Activation ---
if [ -d "$VENV_DIR" ]; then
    echo "Activating Virtual Environment..."
    # Windows Git Bash uses Scripts folder
    if [ -f "$VENV_DIR/Scripts/activate" ]; then
        source "$VENV_DIR/Scripts/activate"
    else
        source "$VENV_DIR/bin/activate"
    fi
else
    echo "Error: Virtual environment not found at $VENV_DIR"
    exit 1
fi

# --- 2. Cleanup & Setup ---
echo "Cleaning up old logs..."
rm -rf "$LOGS_DIR"
mkdir -p "$LOGS_DIR"

# --- 3. Generate gRPC Code ---
echo "Generating gRPC Python files..."
# Using 'python' instead of 'python3' as Windows usually maps to 'python'
python -m grpc_tools.protoc -I"$PROTO_DIR" \
    --python_out="$SCRIPTS_DIR" \
    --grpc_python_out="$SCRIPTS_DIR" \
    "$PROTO_DIR/transaction.proto"

if [ $? -ne 0 ]; then
    echo "Error: gRPC compilation failed. Ensure grpcio-tools is installed."
    exit 1
fi

# --- 4. Launch Simulation ---
echo "Starting Participant P1..."
python "$SCRIPTS_DIR/participant.py" P1 50051 > "$LOGS_DIR/P1_out.log" 2>&1 &
P1_PID=$!

echo "Starting Participant P2..."
python "$SCRIPTS_DIR/participant.py" P2 50052 > "$LOGS_DIR/P2_out.log" 2>&1 &
P2_PID=$!

echo "Starting Coordinator..."
python "$SCRIPTS_DIR/coordinator.py" > "$LOGS_DIR/Coord_out.log" 2>&1 &
C_PID=$!

sleep 2

echo "Running Client Test..."
python "$SCRIPTS_DIR/client.py"

# Kill background processes on exit
kill $P1_PID $P2_PID $C_PID
echo "Test Complete."