#!/usr/bin/env python3
"""PreToolUse hook: reject Bash commands that edit files in place.

Edits made by a shell script (python's open(..., 'w'), sed -i, perl -i) fail
silently when the text to replace isn't there, and the user can't review them
as a diff. The Edit and Write tools fail loudly on a mismatch and show the diff.

Exit code 2 blocks the call; stderr goes back to the agent as the reason.
"""
import json
import re
import sys

PATTERNS = [
    (re.compile(r"""open\([^)]*,\s*\\?['"][wa]"""), "python open(..., 'w')"),  # \\? : quotes escaped inside "..."
    (re.compile(r"\.write_text\("), "python Path.write_text"),
    (re.compile(r"\bsed\s+(?:-[a-zA-Z]+\s+)*-[a-zA-Z]*i"), "sed -i"),
    (re.compile(r"\bperl\s+(?:-[a-zA-Z]+\s+)*-[a-zA-Z]*i"), "perl -i"),
]

event = json.load(sys.stdin)
command = event.get("tool_input", {}).get("command", "")

for pattern, name in PATTERNS:
    if pattern.search(command):
        print(
            f"Blocked: this command edits files with {name}. Edit files with the "
            "Edit or Write tool, which fails loudly when the text doesn't match and "
            "shows the user a diff. Keep Bash for running and checking.",
            file=sys.stderr,
        )
        sys.exit(2)
