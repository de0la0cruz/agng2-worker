# Ollama play test

`play/ollama_play.py` starts this app on localhost and lets a local Qwen model
(through Ollama) drive a short session of real actions through the app's own
interface. The model picks each step from the menu in `play/scenario.json`;
every step is a real request to the running app. The run passes only when every
required action succeeded.

Run it:

    python3 play/ollama_play.py                # default model qwen2.5:7b-instruct
    python3 play/ollama_play.py --model qwen2.5:1.5b-instruct

It needs Ollama on `127.0.0.1:11434` with the model pulled, and a local parent
workspace with the shared `@agng/*` packages installed (set
`AGNG2_PLAY_WORKSPACE`; this extract does not ship them). The harness copies
this repo's tracked files into that workspace's app folder, so the code played
is this repo's code. External services stay in mock mode; no keys are used.

Each run writes `play/results/<slug>-<host>-<UTC>.json` and
`play/results/latest-<host>.json` with pass/fail, model, host label,
timestamps, and every step. A pass is a test fact, not a release claim.
