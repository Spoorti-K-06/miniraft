import os
import random
import asyncio
from fastapi import FastAPI, Request
import httpx

app = FastAPI()

ID = int(os.getenv("ID", "1"))
PORT = int(os.getenv("PORT", "8001"))

# Cluster nodes
nodes = [
    "http://replica1:8001",
    "http://replica2:8002",
    "http://replica3:8003"
]

state = "follower"
term = 0
voted_for = None
log = []
commit_index = -1

leader_id = None
last_heartbeat = asyncio.get_event_loop().time()

# =========================
# 🔁 RAFT BACKGROUND TASK
# =========================

async def election_timer():
    global state, term, voted_for, last_heartbeat

    while True:
        await asyncio.sleep(random.uniform(0.5, 0.8))

        if state == "leader":
            continue

        now = asyncio.get_event_loop().time()

        if now - last_heartbeat > 0.8:
            # Become candidate
            state = "candidate"
            term += 1
            voted_for = ID

            print(f"[Node {ID}] 🟡 Timeout → Becoming CANDIDATE (Term {term})")

            votes = 1

            async with httpx.AsyncClient() as client:
                for node in nodes:
                    if f":{PORT}" in node:
                        continue
                    try:
                        print(f"[Node {ID}] Requesting vote from {node}")
                        res = await client.post(f"{node}/request-vote", json={
                            "term": term,
                            "candidate_id": ID
                        })
                        if res.json().get("vote_granted"):
                            votes += 1
                    except:
                        pass

            if votes >= 2:
                state = "leader"
                print(f"[Node {ID}] ✅ Became LEADER (Term {term})")
                asyncio.create_task(heartbeat())
            else:
                state = "follower"


# =========================
# 💓 HEARTBEAT (LEADER)
# =========================

async def heartbeat():
    global state

    while state == "leader":
        print(f"[Leader {ID}] 💓 Sending heartbeat")

        async with httpx.AsyncClient() as client:
            for node in nodes:
                if f":{PORT}" in node:
                    continue
                try:
                    await client.post(f"{node}/heartbeat", json={
                        "term": term,
                        "leader_id": ID
                    })
                except:
                    pass

        await asyncio.sleep(0.15)


# =========================
# 📡 RPC ENDPOINTS
# =========================

@app.post("/request-vote")
async def request_vote(req: Request):
    global term, voted_for, state

    data = await req.json()

    if data["term"] > term:
        term = data["term"]
        voted_for = None
        state = "follower"

    vote_granted = False

    if voted_for is None:
        voted_for = data["candidate_id"]
        vote_granted = True

    print(f"[Node {ID}] 🗳️ Vote request → Granted: {vote_granted}")

    return {"vote_granted": vote_granted}


@app.post("/heartbeat")
async def receive_heartbeat(req: Request):
    global last_heartbeat, state, leader_id

    data = await req.json()
    last_heartbeat = asyncio.get_event_loop().time()
    leader_id = data["leader_id"]
    state = "follower"

    print(f"[Node {ID}] ❤️ Received heartbeat from Leader {leader_id} → FOLLOWER")

    return {"status": "ok"}


@app.post("/append-entries")
async def append_entries(req: Request):
    global log, commit_index

    data = await req.json()
    entry = data["entry"]

    log.append(entry)
    commit_index += 1

    print(f"[Node {ID}] 📥 Log appended (index {commit_index})")

    return {"status": "ok"}

@app.post("/client-write")
async def client_write(req: Request):
    global log, commit_index, state

    data = await req.json()

    # ❌ Only leader should accept writes
    if state != "leader":
        return {"committed": False}

    # ✅ Use same logic as append-entries
    log.append(data)
    commit_index += 1

    print(f"[Leader {ID}] ✏️ Client write committed (index {commit_index})")

    return {
        "committed": True,
        "entry": data
    }
# ✅ ADD HERE (below client-write)

@app.get("/state")
def get_state():
    return {
        "id": ID,
        "state": state,
        "term": term
    }
# =========================
# 🚀 STARTUP
# =========================

@app.on_event("startup")
async def startup():
    print(f"[Node {ID}] 🔵 Starting as FOLLOWER")
    asyncio.create_task(election_timer())