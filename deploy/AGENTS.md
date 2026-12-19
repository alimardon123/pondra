# deploy/: the image, compose and the chart

```
deploy/   the container image (docker/Dockerfile; tools/image.py lays out its context), a compose
          cluster (compose/) and the Helm chart (helm/pondra); ADR-041
```

`python3 tools/deploy_check.py` builds the image and runs compose; add `python`, `chart`, `helm` (kind) or `service`
for those (`docs/agents/tests.md`).
