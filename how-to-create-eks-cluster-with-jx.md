## Create a cluster:
```
jx create cluster eks --cluster-name    eks-cluster \
                      --domain          covid82.org \
                      --docker-registry 489683348645.dkr.ecr.eu-west-1.amazonaws.com \
                      --nodes           2 \
                      --nodes-min       2 \
                      --nodes-max       2 \
                      --node-type       t2.medium
```
## Create a simple spring boot application:
```
Try this flag:
```
--zones eu-west-1a,eu-west-1b
```
jx create spring -d web -d actuator
```