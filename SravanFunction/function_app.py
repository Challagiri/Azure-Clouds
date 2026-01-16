import azure.functions as func
import azure.durable_functions as df
import logging
import re
import os
from azure.storage.blob import BlobServiceClient

# 1. Initialize the Durable App
app = df.DFApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# -------------------------------------------------------------------------
# HTTP STARTER: Trigger this to start the MapReduce
# URL: http://localhost:7071/api/start_mapreduce
# -------------------------------------------------------------------------


@app.route(route="start_mapreduce")
@app.durable_client_input(client_name="client")
async def http_start(req: func.HttpRequest, client):
    instance_id = await client.start_new("MasterOrchestrator")
    logging.info(f"Started orchestration with ID = '{instance_id}'.")
    return client.create_check_status_response(req, instance_id)

# -------------------------------------------------------------------------
# MASTER ORCHESTRATOR: Coordinates the MapReduce Flow
# -------------------------------------------------------------------------


@app.orchestration_trigger(context_name="context")
def MasterOrchestrator(context: df.DurableOrchestrationContext):
    # STEP 1: Get data from Blob Storage
    # FIX: Changed "word" to "wordcount-input" to match your Azure container
    container_name = "wordcount-input"
    files_data = yield context.call_activity("GetInputDataFn", container_name)

    # STEP 2: MAPPER (Fan-Out)
    map_tasks = []
    for item in files_data:
        map_tasks.append(context.call_activity("Mapper", item))

    # Wait for all parallel Mappers to finish (Fan-In)
    map_results = yield context.task_all(map_tasks)

    # STEP 3: SHUFFLER
    shuffled_data = yield context.call_activity("Shuffler", map_results)

    # STEP 4: REDUCER (Fan-Out)
    reduce_tasks = []
    for word, counts in shuffled_data.items():
        reduce_tasks.append(context.call_activity("Reducer", [word, counts]))

    final_results = yield context.task_all(reduce_tasks)

    # Return as a dictionary (Word: TotalCount)
    return dict(final_results)

# -------------------------------------------------------------------------
# ACTIVITY 1: GetInputDataFn - Reads from Azure Blob Storage
# -------------------------------------------------------------------------


@app.activity_trigger(input_name="containerName")
def GetInputDataFn(containerName: str):
    conn_str = os.getenv("BlobConnectionString")
    if not conn_str:
        return [[0, "Error: BlobConnectionString not found"]]

    service_client = BlobServiceClient.from_connection_string(conn_str)
    container_client = service_client.get_container_client(containerName)

    data = []
    # This will now find the files because the container name is correct
    for blob in container_client.list_blobs():
        blob_client = container_client.get_blob_client(blob.name)
        content = blob_client.download_blob().readall().decode('utf-8')
        for i, line in enumerate(content.splitlines()):
            if line.strip():
                data.append([i, line.strip()])
    return data

# -------------------------------------------------------------------------
# ACTIVITY 2: Mapper - Tokenizes line into words
# -------------------------------------------------------------------------


@app.activity_trigger(input_name="line")
def Mapper(line: list):
    line_text = line[1]
    words = re.findall(r'\w+', line_text.lower())
    return [(w, 1) for w in words]

# -------------------------------------------------------------------------
# ACTIVITY 3: Shuffler - Groups the 1s
# -------------------------------------------------------------------------


@app.activity_trigger(input_name="mapResults")
def Shuffler(mapResults: list):
    shuffled = {}
    for sublist in mapResults:
        for word, count in sublist:
            if word not in shuffled:
                shuffled[word] = []
            shuffled[word].append(count)
    return shuffled

# -------------------------------------------------------------------------
# ACTIVITY 4: Reducer - Sums the 1s
# -------------------------------------------------------------------------


@app.activity_trigger(input_name="reduceInput")
def Reducer(reduceInput: list):
    word, counts = reduceInput
    return (word, sum(counts))
