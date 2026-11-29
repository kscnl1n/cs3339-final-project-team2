# Multicore Scalability of a Real-Time Multiplayer Game Server on AMD EPYC Architecture

## Project Overview

This project investigates how worker-thread concurrency affects multicore scalability, communication throughput, and synchronization overhead on a physical AMD EPYC server.

The primary purpose is to answer:

**How does increasing the number of worker threads affect message-processing throughput, CPU efficiency, and shared-memory contention as concurrent client load increases?**

## Project Implementation

- **C++ multiplayer game server:** Implements the multiplayer game server.
- **C++ load generator:** Simulates players sending updates.
- **Python analysis script:** Processes experiment results and generates graphs.
- **Bash Script:** Automates compilation and the experiment execution.

## Testing Environment

- Texas State University computer science servers
- Zeus is used as the first SSH connection point
- Brooks is used to compile and run the project
- Capi is used optionally as a separate client machine

## Project Files

### `game_server.cpp`

Implements the multiplayer game server:
- Receives player updates.
- Uses I/O loop (receives messages and places them into a shared work queue).
- Uses worker threads (process player updates).
- Send the acknowledges back to clients.

### `load_generator.cpp`

- Simulates multiple players connecting to the server.
- Sends player updates.
- Records the successful messages, throughput, and latency.
- Saves the client side measurements to a CSV file.

### `run_experiment.sh`

- Compiles the C++ programs.
- Starts the server and load generator.
- Runs the experiments.
- Organizes logs, CSV files, and system information into result folders.

### `analyze_results.py`

- Reads experiment CSV files.
- Calculates performance measurements.
- Generates graphs for comparing the different configurations.

## Requirements

- Access to the Texas State University computer science servers (with active TXST account and permissions to Zeus and Brooks)
- SSH access
- Bash shell
- C++ compiler (must support C++17)
- Python 3
- Packages:
  - pandas
  - Matplotlib

## Connecting to TXST Computer Science Servers

1. Open a terminal on your computer.
2. Connect to Zeus using TXST netID:

   ```bash
   ssh netID@zeus.cs.txstate.edu
   ```

3. Once connected connect to Brooks:

   ```bash
   ssh netID@brooks.cs.txstate.edu
   ```

4. Confirm connection:

   ```bash
   hostname
   ```

5. Check CPU information:

   ```bash
   lscpu
   ```

6. Check memory you have available:

   ```bash
   free -h
   ```

**Run experiments on Brooks.**

## Adding Project Files onto Brooks

This portion is for if the project is not already added to Brooks.

1. Add project from local computer to Zeus using WinSCP.
2. Access Zeus and copy to Brooks:

   ```bash
   scp -r project_path netID@brooks.cs.txstate.edu
   ```

3. Verify it was copied successfully.
4. Access Brooks.
5. Move to project directory.
6. List the files:

   ```bash
   ls -l
   ```

7. Make sure all files are included.
8. Make script executable:

   ```bash
   chmod +x run_experiment.sh
   ```

## Running the Experiment

### Maximum Configuration in This README

- **Worker threads:** 1, 2, 4, 8, 16, and 32
- **Players:** 10, 100, 500, and 1000
- **Updates:** 60 updates per second per player

The main purpose is to observe how increasing the worker threads affects server performance, observe if additional workers increase throughput or reduce the latency, and see if adding more workers stops significant performance improvement.

Before running, access Brooks and go to the project directory.

### Run Experiment

```bash
WORKERS="1 2 4 8 16 32" PLAYER="10 100 500 1000" RATE=60 ./run_experiment.sh
```

Experiment runs each worker and player combination. The performance measurements are then recorded.

## Outputs

A results directory is created after a run. In this directory is the information that is used to evaluate the server performance.

### Output Files

| File | Description |
|---|---|
| `client_summary.csv` | Client side measurements |
| `server_summary.csv` | Server side measurements |
| `trial_index.csv` | Info identifying the individual experiment trials |
| `system.txt` | Info about the system that is used for testing |
| `client.csv` | Client measurements for individual trial. Used in analyze results |
| `server.csv` | Server measurements for individual trial |
| `client.log` | Program log output |
| `server.log` | Program log output |

## Analyzing Results

The script `analyze_results.py` is used to read the experiment results and create graphs.

It is written in Python and is run in Visual Studio Code (VS Code).

The graphs that are output compare the performance changes of the number of workers and players.

The results directories should be moved to your local computer for this step.

### Implementing

1. Navigate to your results folders in your local computer.
2. Rename each `client.csv` in each of the different worker and player count folders to an associated name.

   For example, if the folder was `w1_p10_r1`, you would rename the `client.csv` for that file as:

   ```text
   client_w1_p10_r1.csv
   ```

3. After the files are renamed, put the client.csv versions you want to compare in the project folder where you have `analyze_results.py`.
4. Open `analyze_results.py`.
5. Follow the comments on how to add these CSV’s to be analyzed.

### Run the Analysis Script

Run the analysis script in VS Code terminal:

```bash
python analyze_results.py
```
