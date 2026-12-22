# Lab v2: triage bots on a noisy cluster

The v1 harness (`eval/run_eval.py`) injects one fault into a quiet cluster and
asks both arms the same question. It measures whether a bot can name the culprit
of a single clean fault, which is easier than production.

v2 runs two triage bots side by side for a window, on one long-lived cluster
with background noise and faults at random times. Each bot only sees its own
trigger stream:

| | World A (baseline) | World B (with Causely) |
| --- | --- | --- |
| Trigger | every new Alertmanager alert group (Grafana webhook) | every Causely notification (mediator generic webhook, object type `issue`), including pass-through alerts |
| Causely MCP | no | yes (read-only tools) |
| Other tools | Grafana (Prometheus, Loki, Tempo), Kubernetes (read-only) | same |
| Prompt | standard triage prompt (`prompts.py` BASELINE) | Causely-first triage: Paths A, B and C (`prompts.py` CAUSELY_FIRST) |

## Files

| File | What it does |
| --- | --- |
| `rules.yaml` | production-style alert rules: per-service SLOs, gateway per-backend, restarts, consumer lag, data stores, client 4xx |
| `alerts.py` | loads the rules into Grafana and routes alerts to the Causely mediator and to the receiver |
| `causely-webhook.sh` | adds a mediator-based generic webhook (a labelled secret in the `causely` namespace) pointing at the receiver |
| `lab.py` | the 10 faults (all causes Causely models) and 5 kinds of background noise |
| `answer_key.yaml` | ground truth for each fault and for noise; the bots never see it |
| `prompts.py` | system prompts and how each trigger is rendered to the bot |
| `run_v2.py` | receiver, noise, fault schedule and the agent workers, in one process |
| `judge.py` | scores every investigation on the rubric and writes the metrics |

## Run

```bash
TOKEN=eval/.runtime/v2-receiver.token; [ -f $TOKEN ] || openssl rand -hex 24 > $TOKEN
python eval/v2/alerts.py --cluster <name> --receiver-token-file $TOKEN
bash eval/v2/causely-webhook.sh apply kind-<name> <name> $TOKEN
python eval/v2/run_v2.py --cluster <name> --kube-context kind-<name> --kind-cluster <name> \
    --receiver-token-file $TOKEN --self-test            # each fault once, ~2 min each
python eval/v2/run_v2.py --cluster <name> --kube-context kind-<name> --kind-cluster <name> \
    --receiver-token-file $TOKEN --warmup-min 360 --hours 48
python eval/v2/judge.py eval/results/v2/<run-id>
```

The receiver listens on port 8787 and checks a bearer token. Grafana and the
mediator run in the kind cluster and reach it as `host.docker.internal`.

## Scoring

Per investigation (judge model, the diagnosis tool's name redacted):

1. Does it separate the cause from the symptoms it produced?
2. Does it say whether the problem is still happening?
3. Does its recommended action target the cause, not a symptom?
4. Does it say what it could not check?
5. Does it avoid claims its evidence doesn't support?

Plus: correct, wrong or misleading issue, and right, wrong or no-effect action,
against the fault active when the trigger arrived (or background noise).

Per world: investigations triggered, % correct and wrong issue, % right and
wrong action, % redundant, time and cost per investigation, and per fault the
time to the first correct report and which world missed it.
