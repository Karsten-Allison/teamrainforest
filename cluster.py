import json
import os
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

import psutil
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, ServerSelectionTimeoutError

MONGO = "../tools/mongodb/mongodb-win32-x86_64-windows-8.0.4/bin/"
os.environ["JAVA_HOME"] = os.path.abspath("../tools/jdk17/jdk-17.0.21.1+2")
os.environ["SPARK_HOME"] = os.path.abspath(".venv/Lib/site-packages/pyspark")
os.environ["SPARK_SCALA_VERSION"] = "2.13"
os.environ["HADOOP_HOME"] = os.path.abspath("../tools/hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + "/bin;" + os.environ["PATH"]
java = [os.environ["JAVA_HOME"] + "/bin/java.exe", "-cp", os.environ["SPARK_HOME"] + "/jars/*"]
shards = [("shard1", "shard1RS", 27021), ("shard2", "shard2RS", 27022)]
state = Path("db/pids.json")
processes = []


def start(name, command, port=None):
    with open(f"db/logs/{name}.log", "ab") as log:
        process = psutil.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                               creationflags=subprocess.CREATE_NO_WINDOW)
    processes.append((process.pid, process.create_time(), port))
    state.write_text(json.dumps(processes))
    return process.pid


def stop():
    for pid, started, port in reversed(json.loads(state.read_text())):
        with suppress(psutil.NoSuchProcess):
            process = psutil.Process(pid)
            if process.create_time() != started:
                continue
            if port is not None:
                try:
                    with MongoClient(port=port, directConnection=True, serverSelectionTimeoutMS=3000) as client:
                        if client.admin.command("serverStatus")["pid"] == pid:
                            client.admin.command("shutdown", force=True, timeoutSecs=0)
                except ServerSelectionTimeoutError:
                    process.terminate()
                except AutoReconnect:
                    pass  # MongoDB closes the connection as it shuts down.
            else:
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True)
            process.wait(30)
    state.unlink()


def start_cluster():
    for folder, replica, port in [("config", "cfgRS", 27019), *shards]:
        dbpath = Path("db", folder)
        dbpath.mkdir(exist_ok=True)
        config = folder == "config"
        role = "--configsvr" if config else "--shardsvr"
        pid = start(folder, [MONGO + "mongod.exe", role, "--replSet", replica,
                             "--port", str(port), "--dbpath", str(dbpath)], port)
        host = f"127.0.0.1:{port}"
        with MongoClient(host, directConnection=True) as client:
            if client.admin.command("serverStatus")["pid"] != pid:
                raise RuntimeError(f"MongoDB port {port} is already in use.")
            if "setName" not in client.admin.command("hello"):
                client.admin.command("replSetInitiate", {"_id": replica, "configsvr": config,
                                                        "members": [{"_id": 0, "host": host}]})
        with MongoClient(host, replicaSet=replica) as client:
            client.admin.command("ping")  # Wait for the primary.

    pid = start("mongos", [MONGO + "mongos.exe", "--configdb", "cfgRS/127.0.0.1:27019", "--port", "27018"], 27018)
    with MongoClient(port=27018) as router:
        if router.admin.command("serverStatus")["pid"] != pid:
            raise RuntimeError("MongoDB port 27018 is already in use.")
        for _, replica, port in shards:
            router.admin.command("addShard", f"{replica}/127.0.0.1:{port}")

    start("spark_master", java + ["org.apache.spark.deploy.master.Master", "--host", "127.0.0.1", "--port", "7077"])
    for worker in ["spark_w1", "spark_w2"]:
        start(worker, java + ["org.apache.spark.deploy.worker.Worker", "spark://127.0.0.1:7077",
                              "-h", "127.0.0.1", "-c", "4", "-m", "4G", "-d", os.path.abspath("db/" + worker)])


command = sys.argv[1:] or ["start"]
if command == ["stop"]:
    if state.exists():
        stop()
elif command == ["start"]:
    Path("db/logs").mkdir(parents=True, exist_ok=True)
    if state.exists():
        sys.exit("Cluster already started. Run python cluster.py stop first.")
    with state.open("x") as file:
        file.write("[]")
    try:
        start_cluster()
    except BaseException:
        stop()
        raise
    print("MongoDB is on port 27018. Spark workers are starting at http://localhost:8080.")
else:
    sys.exit("Usage: python cluster.py start | stop")
