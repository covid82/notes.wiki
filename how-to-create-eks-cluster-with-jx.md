```
jx create cluster eks --cluster-name    eks-cluster-2 \
                      --domain          covid82.org \
                      --zones           eu-west-1 \
                      --docker-registry 489683348645.dkr.ecr.eu-west-1.amazonaws.com \
                      --nodes           2 \
                      --nodes-min       2 \
                      --nodes-max       2 \
                      --node-type       t2.medium
```

```
jx delete cluster eks --cluster-name    eks-cluster
```