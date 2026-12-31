---
title: Run in Kubernetes
description: Building a generation as Jobs, holding a rollout until it is ready, and what deleting the resources does not delete.
type: how-to
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "How do I run an embedding-generation change in Kubernetes and gate a rollout on it?"
goal: "Run an embedding-generation change as Kubernetes Jobs and gate a rollout on its readiness."
sourceOfTruth:
  - "internal/cli/inference"
  - "examples/kubernetes"
  - "integration/inference_rollout_gate_e2e_test.go"
generated: false
overlaps: []
disposition: keep
---

There is no operator and no custom resource. A generation change in Kubernetes
is the same verbs as everywhere else, run as Jobs, and the only Kubernetes-shaped
decisions are where the specification comes from, where the secrets come from,
and what holds a rollout back.

Complete manifests are in
[`examples/kubernetes`](https://github.com/stokaro/ptah/tree/master/examples/kubernetes).
This page is why they look the way they do.

## The specification comes from the release, not the cluster

Every pod names one OCI reference and nothing else:

```yaml
env:
  - name: PTAH_RELEASE
    value: oci://ghcr.io/example/search-embeddings@sha256:...
```

The release carries the document it was built from, so there is no ConfigMap to
keep in step with a file in a repository, and no chance of two environments
running two copies of a specification that were meant to be one. Publish it once:

```bash
ptah inference plan --spec spec-v2.yaml --db-url "$DB" \
  --publish-evidence oci://ghcr.io/example/search-embeddings:release
```

Then promote that digest. A mutable tag works too, and what it resolved to is
printed on standard error, which is where a pod's logs keep it.

An air-gapped cluster takes the same flag over a directory: copy the release out
with `ptah oci copy oci://... oci-layout://./release`, carry it across, and point
`PTAH_RELEASE` at `oci-layout:///mnt/release`.

## Secrets stay out of argv

`kubectl get pod -o yaml` prints a container's command line in full, and anything
that can read the namespace can read it. Use Secret references. A literal
`--env` value on `kubectl run` also appears in the pod specification.

- Every Job, including the status check, reads `PTAH_DB_URL` through
  `secretKeyRef`.
- A registry Secret supplies `PTAH_OCI_REGISTRY`, `PTAH_OCI_USERNAME` and
  `PTAH_OCI_PASSWORD` through `envFrom`. Set the registry host to match the
  release. Give verify and cutover pull and push access. The other pods
  need pull access only.
- The provider token arrives as whatever variable the specification's
  `credential:` names — `env:PTAH_EMBED_TOKEN`, say — and the specification
  records the reference rather than the value.

A completed Job does not guarantee a published record. Verify and cutover
report a failed attachment in the Job logs and keep their operation's result.
Check `kubectl logs job/ptah-inference-verify` and
`kubectl logs job/ptah-inference-cutover` for `the record was not published`.

Check `--help` for the environment variable beside each flag. Pass
`--provider-config`, `--provider-engine` and `--provider-exchanges` on the
command line. They have no environment binding.

## Building is init containers, in order

The order is not a preference. The outbox has to exist before the boundary is
recorded, or a change made in between is captured by nothing at all. The index
comes after the backfill, because an IVFFlat index trains its lists on the data
present when it is built.

```yaml
initContainers:
  - { name: prepare,  args: ["inference", "prepare", "--worker", "$(POD_NAME)"] }
  - { name: backfill, args: ["inference", "backfill", "--batch-rows", "500"] }
  - { name: catchup,  args: ["inference", "catchup", "--batch-rows", "500"] }
containers:
  - { name: index,    args: ["inference", "index"] }
```

With `restartPolicy: OnFailure`, Kubernetes restarts the container that failed, in
the same pod, and does not repeat the init containers that succeeded. A source
change made after the first `catchup` is therefore not picked up when `index` is
retried. All steps run again only in a new pod, for example after an eviction, and
that is safe: `prepare` finds its own run and leaves it alone, `backfill` resumes from
its last committed checkpoint, `catchup` from its watermark. Nothing restarts
from row one, and a provider timeout six hours into a corpus costs the batch it
was in the middle of.

Keep `parallelism: 1`. Two coordinators cannot corrupt one run — the store checks
a fencing token inside the write rather than trusting a lease it read — but a
second pod would spend the provider budget twice.

## Check readiness before rollout

Run `30-rollout-gate.yaml` as a separate Job in the pipeline. Wait for
completion and inspect its logs before approving cutover.

```bash
kubectl apply -f examples/kubernetes/30-rollout-gate.yaml
kubectl wait --for=condition=complete job/ptah-inference-rollout-gate --timeout=30m
kubectl logs job/ptah-inference-rollout-gate
```

`status --require-ready` reads the source and target. It exits 1 if the
generation fails verification or cannot cut over, and 2 on a command error.
Resolve the cause and recreate the Job to retry. Run a fresh Job for each
rollout. Keep the check out of the Deployment. A pending source write or a
retired run would block pod restarts and scaling.

For a rollout system that reads structured output rather than a status,
`--format json` carries the same answer:

```json
{
  "readiness": {
    "verified": true,
    "cutover_ready": true,
    "approval_required": true,
    "plan_digest": "…",
    "blockers": []
  }
}
```

### The approval is not part of readiness

`approval_required` is reported beside the two conditions rather than folded into
them. A generation waiting for a person to sign is finished; a gate that waited
for the signature would hold a deployment for something given in the same breath
as the cutover, and would never open.

So the gate waits for the state, and a person approves the cutover.

## Cutover is its own Job, and its digest is not a template variable

```yaml
args:
  - inference
  - cutover
  - --approve
  - "<the digest ptah inference status reported>"
  - --approver
  - "<who approved it>"
  - --stabilize-for
  - 24h
```

A pipeline that read the digest and passed it to the same run has approved
nothing. The shape is: read it, have somebody approve it, put it in the manifest,
apply the manifest. Any change to the evidence produces a different plan, and the
approval stops applying — which is what binding it to a digest is for.

## Schedule catch-up after cutover

After the cutover Job succeeds, apply `50-catchup-active.yaml`. It runs
`catchup` for `articles-v2` every five minutes. Choose an interval that
meets your search freshness needs. Keep it running while the application
searches this `outbox` generation. The pointer change starts no worker.

The separate `articles-v1` CronJob in `40-cutover-job.yaml` keeps the
previous generation current during the rollback window. Use one schedule
per run. Stop the previous schedule when you give up rollback. If you roll
back, keep catching up the generation your application reads.

## Deleting the resources deletes no vectors

`kubectl delete` on every manifest here removes no generation, no run state and
no embedding. All of it is in your database. `ptah inference retire` is the only
thing that destroys a generation, and it needs its own approval.

That is deliberate rather than an oversight. A cluster being torn down, a
namespace being cleaned up, or a GitOps controller pruning a resource must not be
able to take a corpus with it.

## What Ptah does not own here

Application traffic. Ptah moves a pointer in its own tables and answers questions
about state; your Deployment, your Service and whatever rollout controller you
run decide where requests go. Connecting the pointer to the SQL your application
runs is yours — see
[Support and limitations](../../reference/support-and-limitations/).

## What is checked, and what is not

`TestInferenceRolloutGateE2E` measures the gate against a live PostgreSQL: exit 1
before the state is there, exit 0 after, and the same answer with the database
URL in the environment and an empty argv.

`TestKubernetesExample_EveryCommandIsOneThisBuildHas` reads the `args` of every
container in the example manifests and checks each against the command tree, so
a verb or flag renamed in the code cannot leave a manifest naming the old
spelling.

No cluster runs these manifests in CI. Their structure — the resource kinds, the
ordering, the secret references — is a reading responsibility.
