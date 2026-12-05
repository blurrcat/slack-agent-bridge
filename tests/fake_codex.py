"""Controllable Codex app server for the Slack-event/stdio integration tests."""

import itertools
import json
import sys
import time
from pathlib import Path

assert sys.argv[-2:] == ["app-server", "--stdio"]
args = sys.argv[1:-2]
mode = args[1] if len(args) > 1 else ""
threads = itertools.count(1)
starts = itertools.count(1)
turns = itertools.count(1)
active = {}
pending = {}
modes = {}
held_ack = None
initialized = False
approval_prompts = {
    "approve", "approve-file-change", "approve-long", "approve-network", "approve-once-only", "approve-stdin",
    "permissions", "permissions-large", "expire-on-steer", "hold", "finish-before-followup",
}
requested_permissions = {"network": {"enabled": True}}


def send(message):
    print(json.dumps(message), flush=True)


def completed(thread, turn, text=None, status="completed"):
    event = {"threadId": thread, "turnId": turn["id"]}
    pending.pop(f"approval-for-{turn['id']}", None)
    if text is not None:
        send({"method": "item/completed", "params": {
            **event, "item": {"type": "agentMessage", "text": text},
        }})
    send({"method": "turn/completed", "params": {**event, "turn": {**turn, "status": status}}})


def approval(thread, turn, prompt):
    request_id = f"approval-for-{turn['id']}"
    pending[request_id] = (thread, prompt)
    permissions = requested_permissions
    if prompt == "permissions-large":
        permissions = {"fileSystem": {"read": ["/" + "x" * 1800]}}
    method = "item/commandExecution/requestApproval"
    if prompt.startswith("permissions"):
        method = "item/permissions/requestApproval"
    elif prompt == "approve-file-change":
        method = "item/fileChange/requestApproval"
    send({
        "id": request_id,
        "method": method,
        "params": {
            "threadId": thread, "turnId": turn["id"],
            **({"permissions": permissions} if prompt.startswith("permissions") else {}),
            **({"command": "echo test --token=fixture-secret"}
               if method == "item/commandExecution/requestApproval" and prompt != "approve-network" else {}),
            **({"availableDecisions": ["accept", "cancel"]} if prompt == "approve-once-only" else {}),
            **({
                "networkApprovalContext": {
                    "host": "example.org", "protocol": "https", "output": "fixture-raw-output",
                },
                "reason": "Fetch the public docs. <@UOTHER>",
            } if prompt == "approve-network" else {}),
            **({"kind": "writeStdin"} if prompt == "approve-stdin" else {}),
            **({"reason": "Long justification. " * 250} if prompt == "approve-long" else {}),
        },
    })


def wait_for_gate(suffix):
    gate = Path(args[0]).with_suffix(suffix)
    deadline = time.monotonic() + 4
    while not gate.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"missing test gate {suffix}")
        time.sleep(0.005)


for line in sys.stdin:
    message = json.loads(line)
    if "method" not in message:
        entry = pending.pop(message["id"], None)
        if entry is None:
            if args:
                with Path(args[0]).open("a") as file:
                    file.write("stale response ignored\n")
            continue
        thread, prompt = entry
        turn = active.pop(thread)
        if prompt in {"question", "secret-question", "permissions-large"}:
            assert "error" in message
            received = "rejected"
        elif prompt == "permissions":
            result = message["result"]
            assert result["permissions"] == requested_permissions
            received = result["scope"]
        else:
            received = message.get("result", {}).get("decision", "rejected")
        send({"method": "serverRequest/resolved", "params": {
            "threadId": thread, "requestId": message["id"],
        }})
        completed(thread, turn, f"decision: {received}")
        if held_ack is not None:
            first, first_turn, rpc_id = held_ack
            completed(first, first_turn, f"{first}: first prompt acknowledged")
            send({"id": rpc_id, "result": {"turn": first_turn}})
            held_ack = None
        continue
    method = message["method"]
    if method == "initialized":
        initialized = True
        continue
    params = message["params"]
    if method == "initialize":
        if mode == "reject-initialize":
            send({"id": message["id"], "error": {"code": -32600, "message": "initialize rejected"}})
            continue
        if mode == "stderr":
            print("test Codex diagnostic", file=sys.stderr, flush=True)
        result = {}
    elif not initialized:
        raise AssertionError("command before initialization")
    elif method == "thread/start":
        attempt = next(starts)
        if (mode == "reject-start" or (mode == "reject-second-start" and attempt == 2)
                or (mode.startswith("reject-first-start") and attempt == 1)):
            send({"id": message["id"], "error": {"code": -32600, "message": "start rejected"}})
            continue
        if mode == "missing-start-id":
            send({"id": message["id"], "result": {"thread": {}}})
            continue
        if mode == "disconnect-on-start":
            break
        if args:
            with Path(args[0]).open("a") as file:
                file.write("started\n")
            with Path(args[0]).with_suffix(".starts").open("a") as file:
                file.write(json.dumps(params) + "\n")
        result = {"thread": {"id": f"codex-{next(threads)}"}}
    elif method == "thread/resume":
        thread_id = params["threadId"]
        if args:
            with Path(args[0]).open("a") as file:
                file.write(f"resumed: {thread_id}\n")
        if mode == "resume-missing":
            send({"id": message["id"], "error": {
                "code": -32600, "message": f"no rollout found for thread id {thread_id}",
            }})
            continue
        if mode == "resume-wrong-id":
            send({"id": message["id"], "error": {
                "code": -32600, "message": "no rollout found for thread id other-thread",
            }})
            continue
        result = {"thread": {"id": "different-id" if mode == "resume-other-id" else thread_id}}
    elif method == "turn/start":
        thread = params["threadId"]
        prompt = params["input"][0]["text"]
        if prompt.startswith("Read context for this joined Slack thread"):
            if mode == "reject-first-prime" and thread == "codex-1":
                send({"id": message["id"], "error": {"code": -32600, "message": "priming rejected"}})
                continue
            with Path(args[0]).with_suffix(".joins").open("a") as file:
                file.write(json.dumps(prompt) + "\n")
            turn = {"id": f"turn-{next(turns)}", "status": "inProgress"}
            send({"method": "turn/started", "params": {"threadId": thread, "turn": turn}})
            send({"id": message["id"], "result": {"turn": turn}})
            if mode == "slow-prime":
                wait_for_gate(".finish-prime")
            text = "SLACK_THREAD_CONTEXT_UNAVAILABLE" if mode == "fail-prime" else "Unsolicited summary"
            completed(thread, turn, text)
            continue
        if prompt == "reject-prompt":
            send({"id": message["id"], "error": {"code": -32600, "message": "prompt rejected"}})
            continue
        finishing = None
        if (existing := active.pop(thread, None)) is not None:
            if modes[thread] == "recovering":
                with Path(args[0]).open("a") as file:
                    file.write("prompt received\n")
                completed(thread, existing)
            elif modes[thread] == "finish-before-followup":
                finishing = existing
            else:
                if modes[thread] == "expire-on-steer":
                    request_id = f"approval-for-{existing['id']}"
                    del pending[request_id]
                    send({"method": "serverRequest/resolved", "params": {
                        "threadId": thread, "requestId": request_id,
                    }})
                completed(thread, existing, "steered: " + prompt)
                send({"id": message["id"], "result": {"turn": existing}})
                continue
        turn = {"id": f"turn-{next(turns)}", "status": "inProgress"}
        send({"method": "turn/started", "params": {"threadId": thread, "turn": turn}})
        if prompt == "progress-with-tools":
            event = {"threadId": thread, "turnId": turn["id"]}
            send({"method": "item/started", "params": {
                **event, "item": {"type": "commandExecution", "id": "command", "command": "tool arguments"},
            }})
            send({"method": "item/commandExecution/outputDelta", "params": {
                **event, "itemId": "command", "delta": "tool output",
            }})
            send({"method": "item/completed", "params": {
                **event, "item": {"type": "commandExecution", "id": "command", "status": "completed"},
            }})
            send({"method": "item/completed", "params": {
                **event, "item": {"type": "reasoning", "id": "reasoning", "summary": ["internal reasoning"]},
            }})
            for delta in ("Checking ", "**the results**."):
                send({"method": "item/agentMessage/delta", "params": {
                    **event, "itemId": "progress", "delta": delta,
                }})
            send({"method": "item/completed", "params": {
                **event, "item": {
                    "type": "agentMessage", "id": "progress", "phase": "commentary", "text": "Checking **the results**.",
                },
            }})
            send({"id": message["id"], "result": {"turn": turn}})
            wait_for_gate(".complete-turn")
            send({"method": "item/completed", "params": {
                **event, "item": {"type": "agentMessage", "id": "answer", "phase": "final_answer", "text": "Done."},
            }})
            completed(thread, turn)
            continue
        if prompt == "reply-before-completion":
            for text in ("first answer", "second answer"):
                send({"method": "item/completed", "params": {
                    "threadId": thread, "turnId": turn["id"], "item": {"type": "agentMessage", "text": text},
                }})
            wait_for_gate(".complete-turn")
            completed(thread, turn)
            send({"id": message["id"], "result": {"turn": turn}})
            continue
        if prompt == "pause-wire-for-expiry":
            approval(thread, turn, prompt)
            send({"id": message["id"], "result": {"turn": turn}})
            wait_for_gate(".expire")
            request_id = f"approval-for-{turn['id']}"
            del pending[request_id]
            send({"method": "serverRequest/resolved", "params": {
                "threadId": thread, "requestId": request_id,
            }})
            wait_for_gate(".resume")
            continue
        if prompt.startswith("large:"):
            completed(thread, turn, "large prompt accepted")
            send({"id": message["id"], "result": {"turn": turn}})
            continue
        if prompt == "wait-for-other-approval":
            held_ack = (thread, turn, message["id"])
            send({"method": "item/completed", "params": {
                "threadId": thread, "turnId": turn["id"],
                "item": {"type": "commandExecution", "status": "completed"},
            }})
            approval(thread, turn, prompt)
            continue
        if prompt == "no-prompt-receipt":
            active[thread] = turn
            modes[thread] = prompt
            send({"method": "item/completed", "params": {
                "threadId": thread, "turnId": turn["id"],
                "item": {"type": "commandExecution", "status": "completed"},
            }})
            approval(thread, turn, prompt)
            continue
        if prompt.startswith("Recover context for an existing Slack thread"):
            # Simulate Codex accepting the next prompt while the recovery turn is still active.
            active[thread] = turn
            modes[thread] = "recovering"
            with Path(args[0]).open("a") as file:
                file.write("recovering\n")
            send({"id": message["id"], "result": {"turn": turn}})
            continue
        if prompt in approval_prompts | {"question", "secret-question"}:
            active[thread] = turn
            modes[thread] = prompt
            send({"method": "item/completed", "params": {
                "threadId": thread, "turnId": turn["id"],
                "item": {"type": "commandExecution", "status": "completed", "aggregatedOutput": "DO NOT EXPOSE"},
            }})
            if prompt in approval_prompts:
                approval(thread, turn, prompt)
            elif prompt in {"question", "secret-question"}:
                request_id = f"question-for-{turn['id']}"
                pending[request_id] = (thread, prompt)
                send({
                    "id": request_id, "method": "item/tool/requestUserInput", "params": {
                        "threadId": thread, "turnId": turn["id"], "questions": [{
                            "id": "language", "header": "Language", "question": "Pick a language.",
                            "isSecret": prompt == "secret-question",
                            "options": [{"label": "Python", "description": "Python"}],
                        }],
                    },
                })
        else:
            # Notifications can arrive before the turn/start response.
            completed(thread, turn, f"{thread}: {prompt}")
        if finishing is not None:
            # Both turns' terminal notifications can be in flight before the receipt.
            completed(thread, finishing, "finished before follow-up")
        result = {"turn": turn}
    elif method == "thread/unsubscribe":
        if args:
            with Path(args[0]).open("a") as file:
                file.write("unsubscribe\n")
        continue  # Unsubscribe does not need to acknowledge a cast.
    elif method == "turn/interrupt":
        if args:
            with Path(args[0]).open("a") as file:
                file.write("interrupt\n")
        thread = params["threadId"]
        if thread not in active:
            send({"id": message["id"], "error": {"code": -32600, "message": f"thread not found: {thread}"}})
            continue
        turn = active.pop(thread)
        assert params["turnId"] == turn["id"]
        completed(thread, turn, status="interrupted")
        continue  # The terminal event, not an RPC reply, tells the Bridge what happened.
    else:
        raise AssertionError(method)
    send({"id": message["id"], "result": result})
