#!/usr/bin/env python3
"""Run one AgentDB compile job with an open-source agent harness, mini-SWE-agent (github.com/SWE-agent/mini-swe-agent,
MIT), instead of Claude Code. Same task text (prompt.md written by the runtime), same job directory, same budget; the
runtime builds and validates whatever the agent leaves, exactly as for the Claude Code backend.
   .venv/bin/python run_mini.py --dir <job dir> [--model anthropic/claude-opus-5-5] [--budget 5] [--wall 2700]
          [--cmd-timeout 900] [--env-file ../../.env.anthropic] [--dry]
stdout: one JSON line per agent step ({"step", "cost", "command", "returncode", "output"}), then one line
{"result": ..., "cost_usd", "api_calls", "tokens", "agent_seconds", "model", "harness"}. The full trajectory (every
message, every command and its output, token usage per call) is saved as <job dir>/trajectory.json.
The API key is read from --env-file into the process environment and never printed.
--dry: a scripted model (no API call) that writes a build.sh which fails, to test the plumbing."""
import argparse, json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("MSWEA_GLOBAL_CONFIG_DIR", os.path.join(HERE, ".mswea"))     # keep mini's config inside the project
os.environ.setdefault("MSWEA_SILENT_STARTUP", "1")
from minisweagent.agents.default import DefaultAgent
from minisweagent.environments.local import LocalEnvironment

HARNESS = "mini-swe-agent " + __import__("minisweagent").__version__

SYSTEM = "You are a helpful assistant that can interact with a computer."
# Our task text, followed by the harness's own rules for issuing commands (from mini-swe-agent's mini.yaml, minus its
# SWE-bench workflow "reproduce the issue, fix the source"). Nothing else is added, so the task matches the Claude Code runs.
INSTANCE = """{{task}}

## How to work in this environment

You can execute bash commands and edit files. You issue at least one command per response; the system executes it in
a subshell and shows you the result; you write your next command. Directory or environment variable changes are not
persistent: every action runs in a new subshell, so prefix commands with `cd {{cwd}} && ...` where needed. A single
command is stopped after {{timeout}} seconds.

Each response should include reasoning text explaining what you are doing and at least one bash tool call.

Create or overwrite a file:
```bash
cat <<'EOF' > newfile.cpp
...
EOF
```
Edit a file: `sed -i 's/old/new/' file`. View lines: `nl -ba file | sed -n '10,20p'`.

When the program is finished and you have checked it as the task asks, end the session with the command
`echo COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT` on its own. After this command you cannot continue.
"""


class LoggingAgent(DefaultAgent):
    """DefaultAgent that prints every executed command and the head of its output as one JSON line (for the job log)."""
    def execute_actions(self, message):
        actions = message.get("extra", {}).get("actions", [])
        outputs = [self.env.execute(a) for a in actions]
        for a, o in zip(actions, outputs):
            print(json.dumps({"step": self.n_calls, "cost": round(self.cost, 4), "command": a.get("command", "")[:2000],
                              "returncode": o.get("returncode"), "output": (o.get("output") or "")[:1500]}), flush=True)
        return self.add_messages(*self.model.format_observation_messages(message, outputs, self.get_template_vars()))


def load_env(path):
    """Read KEY=VALUE lines unless the key is already set (the batch driver passes it and locks the file meanwhile)."""
    if os.environ.get("ANTHROPIC_API_KEY") or not (path and os.access(path, os.R_OK)): return
    if path and os.path.isfile(path):
        for line in open(path):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1); os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def tokens_of(messages):
    """Sum the usage the API reported on every model response in the trajectory."""
    tot = {}
    for m in messages:
        u = (((m.get("extra") or {}).get("response") or {}).get("usage")) or {}
        for k, v in u.items():
            if isinstance(v, int): tot[k] = tot.get(k, 0) + v
    return tot


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True); ap.add_argument("--model", default="anthropic/claude-opus-5-5")
    ap.add_argument("--budget", type=float, default=5.0); ap.add_argument("--wall", type=int, default=2700)
    ap.add_argument("--cmd-timeout", type=int, default=900)
    ap.add_argument("--env-file", default=os.path.join(HERE, "..", "..", ".env.anthropic")); ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()
    d = os.path.abspath(a.dir); task = open(os.path.join(d, "prompt.md"), encoding="utf-8").read()
    if a.dry:
        from minisweagent.models.test_models import DeterministicModel, make_output
        def act(cmd): return make_output("Plan.", [{"command": cmd}], cost=0.0)
        model = DeterministicModel(outputs=[act("ls && head -5 prompt.md"), act("printf 'exit 1\\n' > build.sh && cat build.sh"),
                                            act("echo COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT")])
    else:
        load_env(a.env_file)
        if not os.environ.get("ANTHROPIC_API_KEY"): sys.exit("no ANTHROPIC_API_KEY (looked in the environment and in --env-file)")
        from minisweagent.models.litellm_model import LitellmModel
        model = LitellmModel(model_name=a.model, set_cache_control="default_end")
    # the agent's commands run with the driver's environment minus the API key (blanked), so `env` cannot reveal it
    env = LocalEnvironment(cwd=d, timeout=a.cmd_timeout, env={"PAGER": "cat", "MANPAGER": "cat", "LESS": "-R", "PIP_PROGRESS_BAR": "off",
                                                               "TQDM_DISABLE": "1", "ANTHROPIC_API_KEY": ""})
    agent = LoggingAgent(model, env, system_template=SYSTEM, instance_template=INSTANCE, step_limit=0, cost_limit=a.budget,
                         wall_time_limit_seconds=a.wall, output_path=os.path.join(d, "trajectory.json"))
    agent.extra_template_vars |= {"cwd": d, "timeout": a.cmd_timeout}
    t0 = time.time()
    try: res = agent.run(task)
    except Exception as e: res = {"exit_status": f"error: {type(e).__name__}: {e}"[:300]}
    print(json.dumps({"result": res.get("exit_status"), "cost_usd": round(agent.cost, 4), "api_calls": agent.n_calls,
                      "tokens": tokens_of(agent.messages), "agent_seconds": round(time.time() - t0, 1),
                      "model": "dry" if a.dry else a.model, "harness": HARNESS}), flush=True)


if __name__ == "__main__":
    main()
