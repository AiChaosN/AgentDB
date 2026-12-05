#!/bin/sh
# Start the AgentDB demo server:  ./run.sh [--port 8765] [--agent fake|replay|claude] [--replay-speed N] [--host 127.0.0.1]
# fake = replay: recorded sessions are replayed, no agent runs, no network. claude: live agent sessions (costs money).
# AGENTDB_PYTHON selects the interpreter and with it the DuckDB release of the reference engine
# (e.g. AGENTDB_PYTHON=../ProbeExp/.venv/bin/python for the release the paper measures against).
cd "$(dirname "$0")" && exec "${AGENTDB_PYTHON:-python3}" -m agentdb.server "$@"
