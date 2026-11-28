#!/usr/bin/env python3
#program reads result that are made by the load_generator.cpp
#calculates avg, speedup, and efficency 
#graphs are made to understand the results
# load_generator.cpp uses client.csv as its default output file.
# Reads benchmark CSVs, calculates averages, speedup and efficiency, and makes graphs.
# The runner now produces paired client_summary.csv and server_summary.csv files.

import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # Also works on headless Linux servers.

import matplotlib.pyplot as plt
import pandas as pd


ROOT = Path(__file__).resolve().parent

# Columns that identify an individual experimental trial.
KEYS = ["players", "workers", "repeat"]

# Columns that identify an experimental configuration.
GROUP = ["rate_hz", "players", "workers"]


# Read a summary CSV and verify that its required columns exist.
def read_summary(path, required):
    df = pd.read_csv(path)
    missing = set(required) - set(df.columns)

    if missing:
        raise ValueError(f"{path}: missing columns {sorted(missing)}")

    for col in df.columns:
        df[col] = pd.to_numeric(df[col], errors="raise")

    if df.empty or df[required].isna().any().any():
        raise ValueError(f"{path}: empty data or missing required values")

    if df.duplicated(KEYS).any():
        raise ValueError(f"{path}: duplicate trial identifiers")

    return df


# Load the client and server measurements for an experimental run.
def load_run(folder):
    client = read_summary(folder / "client_summary.csv", KEYS + [
        "rate_hz", "throughput_msg_s", "avg_latency_ms", "p95_latency_ms",
        "offered", "sent", "ack_ok", "ack_rejected", "unanswered",
        "missed_schedule", "rate_limited", "protocol_errors",
        "socket_failures", "control_done", "control_failed"])

    server = read_summary(folder / "server_summary.csv", KEYS + [
        "window_s", "received", "completed", "throughput_msg_s",
        "cpu_cores_used", "avg_queue_wait_us", "avg_queue_lock_us",
        "avg_state_lock_us", "avg_processing_us"])

    # Rename overlapping columns to distinguish client and server throughput.
    client = client.rename(columns={
        "throughput_msg_s": "client_throughput_msg_s"
    })

    server = server.rename(columns={
        "throughput_msg_s": "server_throughput_msg_s",
        "window_s": "server_window_s"
    })

    # Pair the client and server measurements from the same trial.
    data = client.merge(
        server,
        on=KEYS,
        how="outer",
        validate="one_to_one",
        indicator=True
    )

    if not data["_merge"].eq("both").all():
        raise ValueError(f"{folder}: client/server trial mismatch")

    data = data.drop(columns="_merge")

    # Ensure only valid benchmark trials are analyzed.
    invalid = (
        (data.control_done != 1) |
        (data.control_failed != 0) |
        (data.protocol_errors != 0) |
        (data.socket_failures != 0) |
        (data.unanswered != 0) |
        (data.ack_ok <= 0) |
        (data.completed <= 0) |
        (data.server_window_s <= 0) |
        (data.offered <= 0) |
        (data.sent <= 0)
    )

    if invalid.any():
        raise ValueError(
            f"{folder}: {invalid.sum()} invalid trial(s) in summaries"
        )

    # Check that the trial index agrees with the summary CSV files.
    index_path = folder / "trial_index.csv"

    if index_path.exists():
        index = pd.read_csv(index_path)
        failed = index.status.ne("ok").sum()

        if failed:
            print(
                f"WARNING: {folder.name}: "
                f"{failed} failed trial(s) excluded by runner"
            )

        expected = index.loc[index.status.eq("ok"), KEYS]

        if set(map(tuple, expected.to_numpy())) != set(
            map(tuple, data[KEYS].to_numpy())
        ):
            raise ValueError(
                f"{folder}: trial index and summary CSVs disagree"
            )

    data["run"] = str(folder)

    # Keep saturation measurements; they are not automatically failed trials.

    # Percentage of offered messages actually transmitted.
    data["sent_percent"] = 100 * data.sent / data.offered

    # Percentage of offered messages successfully acknowledged.
    data["ack_percent"] = 100 * data.ack_ok / data.offered

    # Percentage of transmitted requests rejected by the server.
    data["rejected_percent"] = 100 * data.ack_rejected / data.sent

    return data


# Reusable graphing function: x is the independent variable, series
# identifies separate lines, and metric is the dependent variable.
def plot_metric(
    data,
    x,
    series,
    metric,
    ylabel,
    title,
    path,
    ideal=False
):

    # Skip unavailable hardware counters rather than treating missing values as zero.
    if metric not in data or not data[metric].notna().any():
        print(f"Skipping {path.name}: no available measurements")
        return

    fig, ax = plt.subplots(figsize=(8, 5))

    for value, subset in data.groupby(series):
        subset = subset.sort_values(x)

        if subset[metric].notna().any():
            ax.plot(
                subset[x],
                subset[metric],
                marker="o",
                label=f"{int(value):,} {series}"
            )

    # Include ideal linear scaling for speedup graphs.
    if ideal:
        xs = sorted(data[x].unique())

        ax.plot(
            xs,
            xs,
            "--",
            color="gray",
            label="Ideal worker speedup"
        )

    ax.set(
        xlabel=x.capitalize(),
        ylabel=ylabel,
        title=title
    )

    ax.set_xticks(sorted(data[x].unique()))
    ax.grid(alpha=0.3)
    ax.legend()

    fig.tight_layout()
    fig.savefig(path, dpi=180)

    plt.close(fig)


def main():

    parser = argparse.ArgumentParser(
        description="Analyze CS3339 benchmark summaries"
    )

    parser.add_argument(
        "runs",
        nargs="*",
        type=Path,
        help="Completed results directories (default: latest under results/)"
    )

    parser.add_argument(
        "--output",
        type=Path,
        help="Output directory"
    )

    args = parser.parse_args()
    folders = args.runs

    # Automatically locate the latest results directory with both summaries.
    if not folders:
        folders = sorted(
            (ROOT / "results").rglob("client_summary.csv"),
            key=lambda p: p.parent.name,
            reverse=True
        )

        folders = [
            p.parent for p in folders
            if (p.parent / "server_summary.csv").is_file()
        ][:1]

    if not folders:
        parser.error(
            "No paired summary CSVs found. Run run_experiment.sh first."
        )

    folders = [p.resolve() for p in folders]

    if len(set(folders)) != len(folders):
        parser.error("The same results directory was supplied twice.")

    for folder in folders:
        print(f"Reading {folder}")

    if len(folders) > 1:
        print(
            "WARNING: pooling runs; ensure hardware and "
            "benchmark settings are comparable."
        )

    # Original examples for manual CSV loading (historical; replaced by paired summaries).

    #for multiple csv reads with different file names for each run
    #data1 = pd.read_csv("client1.csv")
    #data2 = pd.read_csv("client2.csv")
    #data3 = pd.read_csv("client3.csv")
    #data4 = pd.read_csv("client4.csv")

    #data = pd.concat([data1, data2, data3, data4])

    # Combine all requested experimental runs.
    data = pd.concat(
        [load_run(p) for p in folders],
        ignore_index=True
    )




    #calculate average for player and worker counts
    # Average repeated trials at the SAME offered frequency, player and worker count.

    groups = data.groupby(GROUP)

    results = groups.mean(
        numeric_only=True
    ).drop(
        columns="repeat",
        errors="ignore"
    )

    # Number of valid trials per configuration.
    results["trials"] = groups.size()

    # Standard deviation describes variation between repetitions.
    results["server_throughput_std"] = (
        groups.server_throughput_msg_s.std()
    )

    results = results.reset_index()




    #speed and efficency calculaton: compares test with multiple workers to same player count with one worker
    #efficency for how well extra worker being used 

    # Speedup and efficiency use the server's processing throughput, not client ACK rate.
    # Missing one-worker baselines stay blank, not zero.

    #one worker result for same num of players
    baseline = results.loc[
        results.workers.eq(1),
        ["rate_hz", "players", "server_throughput_msg_s"]
    ]

    baseline = baseline.rename(columns={
        "server_throughput_msg_s": "baseline_msg_s"
    })

    results = results.merge(
        baseline,
        on=["rate_hz", "players"],
        how="left"
    )

    #speedup calucation only works if worker result exists

    #SPEEDUP CALCULATION
    results["speedup"] = (
        results.server_throughput_msg_s /
        results.baseline_msg_s
    )

    #EFFICENCY CALCULATION
    results["efficiency"] = (
        100 * results.speedup / results.workers
    )




    # OUTPUT FILES

    output = args.output or (
        folders[0] / "analysis"
        if len(folders) == 1
        else ROOT / "results" / "combined_analysis"
    )

    output.mkdir(parents=True, exist_ok=True)

    # Save raw paired client/server trials.
    data.to_csv(
        output / "paired_trials.csv",
        index=False
    )

    # Save averaged measurements and calculated statistics.
    results.to_csv(
        output / "summary_results.csv",
        index=False
    )




    # GRAPH GENERATION

    # Preserve original graphs and add architecture-oriented measurements.

    metrics = [

        #throughput graph
        #comparing the throughputs across player counts
        (
            "server_throughput_msg_s",
            "throughput",
            "Server processed messages/s"
        ),

        (
            "client_throughput_msg_s",
            "client_throughput",
            "Client successful ACKs/s"
        ),

        #avergae latency graph
        #compare avg latency across the different player counts
        (
            "avg_latency_ms",
            "average_latency",
            "Mean RTT (ms)"
        ),

        #P95 latency graph
        (
            "p95_latency_ms",
            "p95_latency",
            "Mean of trial P95 RTTs (ms)"
        ),

        # CPU utilization graph
        (
            "cpu_cores_used",
            "cpu_utilization",
            "CPU core equivalents"
        ),

        # Time requests spend waiting in the shared work queue
        (
            "avg_queue_wait_us",
            "queue_wait",
            "Queue wait (us)"
        ),

        # Time spent acquiring the shared queue mutex
        (
            "avg_queue_lock_us",
            "queue_lock",
            "Queue lock acquisition (us)"
        ),

        # Time spent acquiring the player state mutex
        (
            "avg_state_lock_us",
            "state_lock",
            "State lock acquisition (us)"
        ),

        # Hardware execution cost per processed message
        (
            "cycles_per_message",
            "cycles_per_message",
            "CPU cycles/message"
        ),

        # Instructions retired per CPU cycle
        (
            "ipc",
            "ipc",
            "Instructions/cycle"
        ),

        # Cache misses recorded by the hardware performance counters
        (
            "cache_misses",
            "cache_misses",
            "Cache misses per trial"
        ),

        # Voluntary operating system context switches
        (
            "voluntary_ctx_switches",
            "voluntary_context_switches",
            "Voluntary context switches/trial"
        ),

        # Involuntary operating system context switches
        (
            "involuntary_ctx_switches",
            "involuntary_context_switches",
            "Involuntary context switches/trial"
        ),

        # Percentage of scheduled messages actually transmitted
        (
            "sent_percent",
            "offered_load_delivery",
            "Sent/offered (%)"
        ),

        # Percentage of scheduled messages successfully acknowledged
        (
            "ack_percent",
            "successful_delivery",
            "Successful ACKs/offered (%)"
        ),

        # Percentage of transmitted messages rejected by the server
        (
            "rejected_percent",
            "rejection_rate",
            "Rejected/sent (%)"
        ),

    ]



    # Separate graphs by frequency so different offered rates are not mixed.
    for rate, subset in results.groupby("rate_hz"):

        #graphs folder
        graphs = output / "graphs" / f"rate_{rate:g}"

        graphs.mkdir(
            parents=True,
            exist_ok=True
        )

        for metric, name, label in metrics:

            # Generate graphs against worker count and player count.
            for x, series in [
                ("workers", "players"),
                ("players", "workers")
            ]:

                plot_metric(
                    subset,
                    x,
                    series,
                    metric,
                    label,
                    f"{label} vs. {x} ({rate:g} Hz/player)",
                    graphs / f"{name}_vs_{x}.png"
                )


        #speedup graph
        plot_metric(
            subset,
            "workers",
            "players",
            "speedup",
            "Speedup (x)",
            f"Fixed-load throughput speedup ({rate:g} Hz/player)",
            graphs / "speedup_vs_workers.png",
            ideal=True
        )


        #efficency
        plot_metric(
            subset,
            "workers",
            "players",
            "efficiency",
            "Efficiency (%)",
            f"Fixed-load parallel efficiency ({rate:g} Hz/player)",
            graphs / "efficiency_vs_workers.png"
        )



    # TERMINAL OUTPUT

    print(
        results[
            [
                "rate_hz",
                "players",
                "workers",
                "trials",
                "server_throughput_msg_s",
                "p95_latency_ms",
                "speedup",
                "efficiency",
                "sent_percent"
            ]
        ].to_string(index=False)
    )


    #for reference: results saved in summary_results.csv and graphs are put in the graphs folder
    #GRAPHS REWRITE THEMSELVES BE AWARE AND MAKE A COPY EVERY RUN

    # Original Windows launch command (historical):
    #run by py -3.15 analyze_results.py 
    #you need python, pandas, and matplotlib for this run

    # On Debian/Linux, use: python3 analyze_results.py

    print(f"\nAnalysis complete: {output.resolve()}")


if __name__ == "__main__":
    main()
