# Kubernetes inference migration example

## What this example demonstrates

These manifests run an embedding-generation change as Kubernetes Jobs and hold
an application's rollout until the generation is verified and ready to cut over.
The specification is not in the cluster: each pod names one OCI release digest,
and the release carries the document it was built from.

Use one Job per step and wait for each result in the release pipeline. Keep
the readiness check out of the application Deployment. A source change can
close the gate again while existing pods continue serving requests.

## Prerequisites

- A Kubernetes cluster and `kubectl`.
- A PostgreSQL database with the pgvector extension, reachable from the cluster.
- An OCI registry holding a release published by
  `ptah inference plan --publish-evidence`.
- Registry credentials for the release repository. Give
  `ptah-inference-registry-reader` pull access and
  `ptah-inference-registry-publisher` pull and push access. Both Secrets
  scope the credentials to the host in `PTAH_OCI_REGISTRY`.
- An embedding endpoint the cluster can reach.

Nothing here needs a Ptah account, a hosted control plane, or a Ptah-run
endpoint.

## Run

Replace the example Secret values, the release digests, and the registry
references, then apply the files in order. Each step is a decision, so they are
applied one at a time rather than as a directory:

```bash
kubectl apply -f examples/kubernetes/00-secrets.yaml
kubectl apply -f examples/kubernetes/10-build-job.yaml
kubectl wait --for=condition=complete job/ptah-inference-build --timeout=6h

kubectl apply -f examples/kubernetes/20-verify-job.yaml
kubectl wait --for=condition=complete job/ptah-inference-verify --timeout=30m

kubectl apply -f examples/kubernetes/30-rollout-gate.yaml
kubectl wait --for=condition=complete job/ptah-inference-rollout-gate --timeout=30m
kubectl logs job/ptah-inference-rollout-gate
```

The status Job reads `PTAH_DB_URL` through `secretKeyRef`. Keep the URL out
of `kubectl run --env`, which copies the value into the pod specification.
Read `readiness.plan_digest` in the log. Ask the approver to check the plan,
then enter the approved digest and the approver in `40-cutover-job.yaml`.
This example replaces `articles-v1`. For a first generation, omit the
previous generation's CronJob and the stabilization window.

```bash
kubectl apply -f examples/kubernetes/40-cutover-job.yaml
kubectl wait --for=condition=complete job/ptah-inference-cutover --timeout=30m
kubectl apply -f examples/kubernetes/50-catchup-active.yaml
```

Roll out your application after the cutover succeeds. Keep the `articles-v2`
schedule running while you search that generation. The outbox records writes.
Only `catchup` updates vectors. Maintain `articles-v1` separately until you
give up rollback. Avoid running two schedules for the same run.

## Expected result

The build Job completes when the corpus is embedded, caught up and indexed. The
verify Job completes when every deterministic layer passes, and fails with exit
1 when one does not. Verify and cutover try to attach a record to the release.
A failed attachment does not fail either Job. Check both logs for
`the record was not published` before relying on registry evidence. The
verification file is on a temporary volume. Save it before removing the pod.

The gate Job exits 0 when the generation is verified and ready. Approval
is separate. If the Job fails, read its logs, fix the blockers and recreate
the Job before proceeding. Recreate it for each rollout so a successful
Job from another rollout cannot authorize this one.

## Verify

```bash
kubectl logs job/ptah-inference-verify
kubectl logs job/ptah-inference-cutover
kubectl logs job/ptah-inference-rollout-gate
kubectl get cronjob ptah-inference-catchup-active
```

`TestInferenceRolloutGateE2E` measures the contract these manifests depend on
against a live database: `--require-ready` exits 1 before the state is there and
0 after, and the same answer comes back with the database URL in the environment
and an empty argv.

`TestKubernetesExample_EveryCommandIsOneThisBuildHas` reads the `args` of every
container in these files and checks each one against the command tree, so a verb
or a flag renamed in the code cannot leave a manifest naming the old spelling.

## Cleanup

Remove these schedules only when the example is out of service.

```bash
kubectl delete -f examples/kubernetes/50-catchup-active.yaml
kubectl delete -f examples/kubernetes/40-cutover-job.yaml
kubectl delete -f examples/kubernetes/30-rollout-gate.yaml
kubectl delete -f examples/kubernetes/20-verify-job.yaml
kubectl delete -f examples/kubernetes/10-build-job.yaml
kubectl delete -f examples/kubernetes/00-secrets.yaml
```

Deleting every one of these removes no vector and no generation. The run state,
the registry rows and the embeddings are in your database, and
`ptah inference retire` is the only thing that destroys them — deliberately, so
that a cluster being torn down cannot take a corpus with it.

## Learn more

- [Run in Kubernetes](../../docs/site/src/content/docs/inference/guides/run-in-kubernetes.md)
- [Production rollout](../../docs/site/src/content/docs/inference/strategies/production-rollout.md)
- [Exit codes](../../docs/exit_codes.md)
