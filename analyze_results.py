#program reads result that are made by the load_generator.cpp
#calculates avg, speedup, and efficency 
#graphs are made to understand the results
# load_generator.cpp uses client.csv as its default output file.
import os

import pandas as pd
import matplotlib.pyplot as plt



data = pd.read_csv("client.csv")


#for multiple csv reads with different file names for each run
#data1 = pd.read_csv("client1.csv")
#data2 = pd.read_csv("client2.csv")
#data3 = pd.read_csv("client3.csv")
#data4 = pd.read_csv("client4.csv")

data = pd.read_csv("client.csv")
#data = pd.concat([data1, data2, data3, data4])



needed_columns = [
    "workers", "players","throughput_msg_s", "avg_latency_ms", "p95_latency_ms"
]

if "workers" not in data.columns:
    print("missing workers column")
    exit()
if "players" not in data.columns:
    print("missing players column")
    exit()
if "throughput_msg_s" not in data.columns:
    print("missing throughput column")
    exit()
if "avg_latency_ms" not in data.columns:
    print("missing average latency column")
    exit()
if "p95_latency_ms" not in data.columns:
    print("missing P95 latency column")
    exit()

data["workers"] = pd.to_numeric(data["workers"], errors="coerce")
data["players"] = pd.to_numeric(data["players"], errors="coerce")

data["throughput_msg_s"] = pd.to_numeric(data["throughput_msg_s"], errors="coerce")
data["avg_latency_ms"] = pd.to_numeric(data["avg_latency_ms"], errors="coerce")
data["p95_latency_ms"] = pd.to_numeric(data["p95_latency_ms"], errors="coerce")




data = data.dropna(subset=needed_columns)
if len(data) == 0:
    raise ValueError("there are no benchmark results in client.csv.")



#calculate average for player and worker counts
results = data.groupby(["players", "workers"]).mean(numeric_only=True).reset_index()




#speed and efficency calculaton: compares test with multiple workers to same player count with one worker
#efficency for how well extra worker being used 
results["speedup"] = 0.0
results["efficiency"] = 0.0

for index, row in results.iterrows():
    #one worker result for same num of players
    one_worker = results[
        (results["players"] == row["players"]) &
        (results["workers"] == 1)
    ]

    
    #speedup calucation only works if worker result exists
    if len(one_worker) > 0:
        one_worker_throughput = one_worker.iloc[0]["throughput_msg_s"]
        if one_worker_throughput > 0:
            #SPEEDUP CALCULATION
            speedup = row["throughput_msg_s"] / one_worker_throughput
            #EFFICENCY CALCULATION
            efficiency = speedup / row["workers"] * 100
            results.loc[index, "speedup"] = speedup
            results.loc[index, "efficiency"] = efficiency

results.to_csv("summary_results.csv", index=False)



#graphs folder
os.makedirs("graphs", exist_ok=True)


player_counts = sorted(results["players"].unique())



#throughput graph
plt.figure()

for players in player_counts:
    player_results = results[results["players"] == players]
    plt.plot(
        player_results["workers"],
        player_results["throughput_msg_s"],
        marker="o",
        label=str(int(players)) + " players"
    )
plt.title("throughput vs. worker threads")
plt.xlabel("worker threads")
plt.ylabel("successful messages per second")
plt.legend()
plt.grid()
plt.savefig("graphs/throughput_vs_workers.png")
plt.close()



#avergae latency graph
plt.figure()
for players in player_counts:
    player_results = results[results["players"] == players]
    plt.plot(
        player_results["workers"],
        player_results["avg_latency_ms"],
        marker="o",
        label=str(int(players)) + " players"
    )


plt.title("average latency VS. worker threads")
plt.xlabel("worker threads")
plt.ylabel("average latency(ms)")
plt.legend()
plt.grid()
plt.savefig("graphs/average_latency_vs_workers.png")
plt.close()

#P95 latency graph
plt.figure()
for players in player_counts:
    player_results = results[results["players"] == players]
    plt.plot(
        player_results["workers"],
        player_results["p95_latency_ms"],
        marker="o",
        label=str(int(players)) + " players"
    )
plt.title("P95 latency vs. worker threads")
plt.xlabel("worker threads")
plt.ylabel("P95 latency(ms)")
plt.legend()
plt.grid()
plt.savefig("graphs/p95_latency_vs_workers.png")
plt.close()

#speedup graph
plt.figure()
for players in player_counts:
    player_results = results[results["players"] == players]
    plt.plot(
        player_results["workers"],
        player_results["speedup"],
        marker="o",
        label=str(int(players)) + " players"
    )
plt.title("speedup vs. worker threads")
plt.xlabel("worker threads")
plt.ylabel("speedup")
plt.legend()
plt.grid()
plt.savefig("graphs/speedup_vs_workers.png")
plt.close()


#efficency
plt.figure()
for players in player_counts:
    player_results = results[results["players"] == players]
    plt.plot(
        player_results["workers"],
        player_results["efficiency"],
        marker="o",
        label=str(int(players)) + " players"
    )
plt.title("parallel efficiency vs. worker threads")
plt.xlabel("worker threads")
plt.ylabel("efficiency (%)")
plt.legend()
plt.grid()
plt.savefig("graphs/efficiency_vs_workers.png")
plt.close()

#comparing the throughputs across player counts
plt.figure()
for workers in sorted(results["workers"].unique()):
    worker_results = results[results["workers"] == workers]
    plt.plot(
        worker_results["players"],
        worker_results["throughput_msg_s"],
        marker="o",
        label=str(int(workers)) + " workers"
    )
plt.title("throughput vs. number of players")
plt.xlabel("number of players")
plt.ylabel("successful messages per second")
plt.legend()
plt.grid()
plt.savefig("graphs/throughput_vs_players.png")
plt.close()


#compare avg latency across the different player counts
plt.figure()
for workers in sorted(results["workers"].unique()):
    worker_results = results[results["workers"] == workers]
    plt.plot(
        worker_results["players"],
        worker_results["avg_latency_ms"],
        marker="o",
        label=str(int(workers)) + " workers"
    )
plt.title("average latency vs. number of players")
plt.xlabel("number of players")
plt.ylabel("average Latency(ms)")
plt.legend()
plt.grid()
plt.savefig("graphs/average_latency_vs_players.png")
plt.close()


#for reference: results saved in summary_results.csv and graphs are put in the graphs folder
#GRAPHS REWRITE THEMSELVES BE AWARE AND MAKE A COPY EVERY RUN
#run by py -3.15 analyze_results.py 
#you need python, pandas, and matplotlib for this run
print("analysis done")
