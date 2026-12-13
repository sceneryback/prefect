# prefect-kubernetes

<p align="center">
    <a href="https://pypi.python.org/pypi/prefect-kubernetes/" alt="PyPI version">
        <img alt="PyPI" src="https://img.shields.io/pypi/v/prefect-kubernetes?color=26272B&labelColor=090422"></a>
    <a href="https://pypistats.org/packages/prefect-kubernetes/" alt="Downloads">
        <img src="https://img.shields.io/pypi/dm/prefect-kubernetes?color=26272B&labelColor=090422" /></a>
</p>

See the docs at [https://www.prefect.io/docs/integrations/prefect-kubernetes](https://www.prefect.io/docs/integrations/prefect-kubernetes) for more information.

## Run a flow with a namespaced Kubernetes resource

A Kubernetes worker can submit a single workload described by YAML or a Python
dictionary in `job_variables["resource_manifest"]`. The worker discovers its API
from `apiVersion` and `kind`. Omitting the manifest keeps the usual `batch/v1`
Job behavior.

### Configure a dedicated work pool

Install the same version of this integration on the CLI and all workers in the
pool. Create a pool with the current template. For an existing customized pool,
merge the `resource_manifest` and `resource_variables` entries in both
`variables.properties` and `job_configuration` from the exported template.

```bash
prefect work-pool get-default-base-job-template --type kubernetes --file template.json
prefect work-pool create training --type kubernetes --base-job-template template.json

export PREFECT_INTEGRATIONS_KUBERNETES_WORKER_ALLOWED_RESOURCE_TYPES='["work.example.io/v1/XXXJob"]'
export PREFECT_INTEGRATIONS_KUBERNETES_OBSERVER_NAMESPACES=prefect-runs
prefect worker start --type kubernetes --pool training
```

The allowlist defaults to empty and applies only to manifest submissions.
Grant the worker Kubernetes API discovery access and namespaced `create` and
`delete` permissions on the selected resource, in addition to its usual observer
permissions. Only enable this for trusted deployment authors. Anyone who can
override the manifest can choose the Pod spec, including images, service
accounts and volumes. Enforce those restrictions through Kubernetes admission
policies and namespace isolation.

### Define the workload

The following illustrative `xxxjob.yaml` assumes an installed controller that
starts one driver Pod from `spec.driver` and manages separate compute replicas.
Adapt the fields to the schema of your installed resource.

```yaml
apiVersion: work.example.io/v1
kind: XXXJob
metadata:
  generateName: "train-{{ variables.team }}-"
spec:
  replicas: "{{ variables.replicas }}"
  driver: "{{ pod_template }}"
```

Pass the file contents when registering your flow. The worker never reads a
file path from the deployment. Build the image with the flow code first.

```python
from pathlib import Path

from training import train

train.deploy(
    name="distributed",
    work_pool_name="training",
    image="registry.example.com/train:1",
    build=False,
    push=False,
    job_variables={
        "namespace": "prefect-runs",
        "service_account_name": "prefect-flow",
        "resource_manifest": Path("xxxjob.yaml").read_text(encoding="utf-8"),
        "resource_variables": {"team": "ml", "replicas": 4},
        "env": {"DATASET": "train", "EPOCHS": "10"},
    },
)
```

A whole-value placeholder preserves its type, so `replicas` is an integer.
Use `{{ variables.* }}` for your own fields, including lists and mappings.
Run-level overrides replace the entire `resource_variables` mapping. Prefect
merges `env` by name. Keep credentials in Kubernetes Secrets, outside deployment
data.

Use `{{ pod_template }}` to insert the prepared pool Pod template, including its
image, arguments, resources, labels and environment. To customize the driver
instead, replace the `driver` field with the following fragment. Explicit
templates must include `{{ env }}` to pass the flow run ID and Prefect settings.
Only the driver should execute the Prefect flow.

```yaml
driver:
  metadata:
    labels: "{{ labels }}"
    annotations: "{{ annotations }}"
  spec:
    restartPolicy: Never
    serviceAccountName: prefect-flow
    containers:
      - name: driver
        image: "{{ image }}"
        args: "{{ command }}"
        env: "{{ env }}"
        envFrom:
          - secretRef:
              name: training-secrets
```

### Lifecycle and limitations

- The worker sets the resource namespace from `job_variables.namespace`, rejects
  conflicting namespaces, and merges Prefect labels and annotations. Omitting
  both `metadata.name` and `metadata.generateName` uses the Job name prefix.
- The driver must run the Prefect engine and reach the Prefect API. The worker
  returns after creation. The existing observer watches labeled Pods and native
  Jobs. It cannot infer success or failure from arbitrary controller status
  fields. Monitor failures before driver startup and configure controller cleanup.
- Pending-run cancellation uses the original API version, kind, namespace,
  name and UID when worker cancellation is enabled. The operator controls
  retries and the lifetime of child resources.
- Use a single namespaced object. Lists, multi-document YAML, YAML aliases and
  worker environment lookups such as `{{ $HOME }}` are unsupported. Existing
  Prefect API Secret references are preserved. Use pre-created image pull Secrets
  and `envFrom` for workload credentials. Manifest mode rejects
  `registry_credentials` and `store_env_as_secret` because their cleanup depends on
  native Job ownership.
