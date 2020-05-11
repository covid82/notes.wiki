### AWS Instance
* Create a new EC2 instance:
  * **type**: t2.micro;
  * **image**: Amazon Linux 2 AMI (HVM), SSD Volume Type - ami-06ce3edf0cff21f07;
* Login to the created instance;
* Configure aws cli:
```
aws configure
```
* Update repo:
```
sudo yum update -y
```

* Install Java 11:
```
sudo amazon-linux-extras install java-openjdk11
java --version
```

* Create ~/bin and add it to PATH:
```
mkdir -p $HOME/bin
echo 'export PATH=$PATH:$HOME/bin' >> ~/.bashrc
```

* Install kubectl:
```
curl -o kubectl https://amazon-eks.s3.us-west-2.amazonaws.com/1.16.8/2020-04-16/bin/linux/amd64/kubectl
chmod +x ./kubectl
mkdir -p $HOME/bin && cp ./kubectl $HOME/bin/kubectl && export PATH=$PATH:$HOME/bin
kubectl version --short --client
```

* Install aws-iam-authenticator:
```
curl -o aws-iam-authenticator https://amazon-eks.s3.us-west-2.amazonaws.com/1.16.8/2020-04-16/bin/linux/amd64/aws-iam-authenticator
chmod +x ./aws-iam-authenticator
mkdir -p $HOME/bin && cp ./aws-iam-authenticator $HOME/bin/aws-iam-authenticator && export PATH=$PATH:$HOME/bin
aws-iam-authenticator help
```
### Git
* Install Git:
```
sudo yum install git -y
```
* Verify installation:
```
git version
```
### JX
* Install jx:
```
curl -L https://github.com/jenkins-x/jx/releases/download/v2.1.31/jx-linux-amd64.tar.gz | tar xzv 
sudo mv jx /usr/bin
```
* Verify installation:
```
jx --version
```
* Provision EKS cluster: (without installing JX for now):
```
jx create cluster eks --skip-installation
```
* Fork JX Boot Config repo:
```
https://github.com/jenkins-x/jenkins-x-boot-config
```
* Clone the forked environment project:
```
git clone https://github.com/covid82/jenkins-x-boot-config.git env-cluster-dev
```
* Change to the repo dir:
```
cd env-cluster-dev
```
* Edit jx-requirements.yml:
```
cluster:
  clusterName: "env-cluster-dev"
  environmentGitOwner: "covid82"
  provider: eks
  zone: "eu-west-1"
  registry: "489683348645.dkr.ecr.eu-west-1.amazonaws.com"
...
ingress:
  domain: "covid82.org"
...
storage:
  logs:
    enabled: true
  reports:
    enabled: true
  repository:
    enabled: true
```
* Run jx boot:
```
jx boot
```






### Create a cluster:
```
jx create cluster eks --cluster-name    eks-cluster \
                      --domain          covid82.org \
                      --zones eu-west-1a,eu-west-1b \
                      --docker-registry 489683348645.dkr.ecr.eu-west-1.amazonaws.com \
                      --nodes           2 \
                      --nodes-min       2 \
                      --nodes-max       2 \
                      --node-type       t2.medium
```
### Create a simple spring boot application:
```
jx create project
```