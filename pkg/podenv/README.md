# podenv

Resolves a Pod's environment the way virtual-kubelet does before it calls `CreatePod`, so the
Provisioner can do it before the Pod is bound.

The resolver is copied from [virtual-kubelet](https://github.com/virtual-kubelet/virtual-kubelet)
v1.13.0, whose `internal/` packages another module cannot import. Much of that was itself copied
from Kubernetes; see virtual-kubelet's `internal/podutils/README.md` for the upstream locations.

| file | copied from (virtual-kubelet v1.13.0) | changes |
|------|---------------------------------------|---------|
| `env.go` | `internal/podutils/env.go` | `*manager.ResourceManager` became `Resources`, whose calls take a context; logging uses controller-runtime's logger |
| `envvars.go` | `internal/podutils/envvars.go` | package name |
| `helper.go` | `internal/podutils/helper.go` | package name |
| `env_test.go` | `internal/podutils/env_internal_test.go` | package name, `testutil` import (its helpers are in `fakes_test.go`) |
| `expansion/` | `internal/expansion` | none (Go BSD license, see `expansion/LICENSE`) |

Keep the copies as they are, so a diff against a newer virtual-kubelet stays readable. When
bumping virtual-kubelet, diff these files against the new release and port what changed.

Behaviour worth knowing, kept from the original: a `status.*` fieldRef (`status.hostIP`,
`status.podIP`) is refused with `unsupported fieldPath`, and a `resourceFieldRef` is skipped.
