# DRA driver CRDs

These files are copied without modification from
[`kubernetes-sigs/dra-driver-nvidia-gpu` at commit
`fcc79785e778bf01701bcd7e4663ea40f494e500`](https://github.com/kubernetes-sigs/dra-driver-nvidia-gpu/tree/fcc79785e778bf01701bcd7e4663ea40f494e500/deployments/helm/dra-driver-nvidia-gpu/crds)
(upstream main during v0.6.0 development). They are upstream-generated assets; do not edit
them locally. To update, copy all three CRDs from the desired upstream revision,
update this reference, and run `make sync-crds`.

`make sync-crds` copies these files into the Helm chart and OLM bundle alongside
the operator-generated CRDs. `make validate-generated-assets` checks the copies.

The OLM build includes this directory via `config/manifests`. The shared
Kustomize manifests used by `make uninstall` and `make undeploy` omit it.
