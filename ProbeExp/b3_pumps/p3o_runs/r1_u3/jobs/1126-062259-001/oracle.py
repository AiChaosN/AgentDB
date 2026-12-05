#!/usr/bin/env python3
import sys
sys.path.insert(0, '/tmp/scratch/p3o/runtime')
from agentdb.agents import job_cli
job_cli('oracle', '/path/to/AgentDB/ProbeExp/b3_pumps/p3o_runs/a567bb5d0b/jobs/1126-062259-001', sys.argv[1:])
